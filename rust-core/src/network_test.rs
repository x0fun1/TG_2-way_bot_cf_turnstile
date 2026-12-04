use crate::bot::State;
use anyhow::{Context, Result};
use serde_json::{Value, json};
use ssh2::Session as SshSession;
use std::{
    collections::HashMap,
    io::Read,
    net::{TcpStream, ToSocketAddrs},
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};
use teloxide::{
    prelude::*,
    types::{CallbackQuery, InlineKeyboardButton, InlineKeyboardMarkup, MessageId},
};
use tokio::sync::Mutex;

#[derive(Clone)]
pub struct NetworkConfig {
    pub data: Value,
    path: String,
}
impl NetworkConfig {
    pub fn load(default_admins: &[i64]) -> Self {
        let path = "./data/network_test_config.json".to_string();
        let exists = Path::new(&path).exists();
        let mut data = std::fs::read_to_string(&path)
            .ok()
            .and_then(|s| serde_json::from_str::<Value>(&s).ok())
            .filter(Value::is_object)
            .unwrap_or_else(
                || json!({"ADMIN_USERS":default_admins,"AUTHORIZED_USERS":[],"SERVERS":[]}),
            );
        if !exists {
            data["ADMIN_USERS"] = json!(default_admins)
        }
        for (key, default) in [
            ("ADMIN_USERS", json!(default_admins)),
            ("AUTHORIZED_USERS", json!([])),
            ("SERVERS", json!([])),
        ] {
            if data.get(key).and_then(Value::as_array).is_none() {
                data[key] = default;
            }
        }
        Self { data, path }
    }
    pub fn save(&self) -> Result<()> {
        if let Some(parent) = Path::new(&self.path).parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::write(&self.path, serde_json::to_vec_pretty(&self.data)?)?;
        Ok(())
    }
    fn is_admin(&self, id: i64) -> bool {
        self.data["ADMIN_USERS"]
            .as_array()
            .is_some_and(|a| a.iter().any(|x| x.as_i64() == Some(id)))
    }
    fn authorized(&self, id: i64) -> bool {
        self.is_admin(id)
            || self.data["AUTHORIZED_USERS"]
                .as_array()
                .is_some_and(|a| a.iter().any(|x| x.as_i64() == Some(id)))
    }
    pub fn servers(&self) -> Vec<Value> {
        self.data["SERVERS"].as_array().cloned().unwrap_or_default()
    }

    fn remove_server(&mut self, expected: &Value) -> Result<bool> {
        let mut updated = self.clone();
        let servers = updated.data["SERVERS"]
            .as_array_mut()
            .context("SERVERS must be an array")?;
        let Some(index) = servers.iter().position(|server| server == expected) else {
            return Ok(false);
        };
        servers.remove(index);
        updated.save()?;
        *self = updated;
        Ok(true)
    }
}

#[derive(Clone, Default)]
struct SessionState {
    chat: Option<ChatId>,
    prompt: Option<MessageId>,
    operation: String,
    server: Option<usize>,
    target: Option<String>,
    mode: Option<String>,
    ping_count: usize,
    awaiting_target: bool,
    draft: Vec<String>,
    removal_choices: Vec<Value>,
}
#[derive(Clone)]
pub struct NetworkService {
    pub config: NetworkConfig,
    sessions: Arc<Mutex<HashMap<i64, SessionState>>>,
    last_action: Arc<Mutex<HashMap<i64, Instant>>>,
}
impl NetworkService {
    pub fn load(admins: &[i64]) -> Self {
        Self {
            config: NetworkConfig::load(admins),
            sessions: Arc::new(Mutex::new(HashMap::new())),
            last_action: Arc::new(Mutex::new(HashMap::new())),
        }
    }
}

pub async fn command(
    bot: &Bot,
    msg: &Message,
    state: &State,
    user: i64,
    text: &str,
) -> Result<Option<String>> {
    let trimmed = text.trim();
    let split = trimmed.find(char::is_whitespace).unwrap_or(trimmed.len());
    let command = trimmed[..split].split('@').next().unwrap_or("");
    let args = trimmed[split..].trim();
    if ![
        "/ping",
        "/nexttrace",
        "/adduser",
        "/rmuser",
        "/addserver",
        "/rmserver",
        "/install_nexttrace",
        "/cancel",
    ]
    .contains(&command)
    {
        return Ok(None);
    }
    let mut service = state.network.lock().await;
    if command == "/cancel" {
        let mut sessions = service.sessions.lock().await;
        return if sessions
            .get(&user)
            .is_some_and(|session| session.chat == Some(msg.chat.id))
        {
            sessions.remove(&user);
            Ok(Some("已取消网络测试操作。".into()))
        } else {
            Ok(None)
        };
    }
    if command == "/adduser" || command == "/rmuser" {
        if !service.config.is_admin(user) {
            return Ok(Some("你不是网络测试管理员，无法执行此操作。".into()));
        }
        let Some(id) = args
            .split_whitespace()
            .next()
            .and_then(|s| s.parse::<i64>().ok())
        else {
            return Ok(Some(format!("用法：{command} <user_id>")));
        };
        let list = service.config.data["AUTHORIZED_USERS"]
            .as_array_mut()
            .context("AUTHORIZED_USERS must be an array")?;
        if command == "/adduser" {
            if !list.iter().any(|v| v.as_i64() == Some(id)) {
                list.push(json!(id));
                service.config.save()?;
                return Ok(Some(format!("成功添加用户 {id} 到授权名单。")));
            }
            return Ok(Some("用户已在授权名单中。".into()));
        }
        let before = list.len();
        list.retain(|v| v.as_i64() != Some(id));
        if before > list.len() {
            service.config.save()?;
            return Ok(Some(format!("已将用户 {id} 从授权名单移除。")));
        }
        return Ok(Some("用户不在授权名单中。".into()));
    }
    if command == "/addserver" {
        if !service.config.is_admin(user) {
            return Ok(Some("只有网络测试管理员可以添加服务器。".into()));
        }
        if args.is_empty() {
            service.sessions.lock().await.insert(
                user,
                SessionState {
                    chat: Some(msg.chat.id),
                    operation: "addserver".into(),
                    awaiting_target: true,
                    ..Default::default()
                },
            );
            return Ok(Some("请输入服务器名称。可随时发送 /cancel 取消。".into()));
        }
        let fields = server_fields(args);
        if fields.len() != 5 || fields.iter().any(String::is_empty) {
            return Ok(Some(
                "用法：/addserver <名称> <主机> <端口> <用户名> <密码>".into(),
            ));
        }
        if !valid_target(&fields[1]) {
            return Ok(Some("请输入有效的 SSH 主机名或 IP 地址。".into()));
        }
        let Some(port) = server_port(&fields[2]) else {
            return Ok(Some("端口必须是 1–65535 之间的数字。".into()));
        };
        service.config.data["SERVERS"].as_array_mut().unwrap().push(json!({"name":fields[0],"host":fields[1],"port":port,"username":fields[3],"password":fields[4]}));
        service.config.save()?;
        let _ = bot.delete_message(msg.chat.id, msg.id).await;
        return Ok(Some("测试服务器已添加。".into()));
    }
    if command == "/rmserver" {
        if !service.config.is_admin(user) {
            return Ok(Some("只有网络测试管理员可以删除服务器。".into()));
        }
        let servers = service.config.servers();
        if servers.is_empty() {
            return Ok(Some("当前没有配置服务器。".into()));
        }
        if args.is_empty() {
            return start_session(bot, msg, &service, user, "remove", None, 0).await;
        }
        let name = shlex::split(args)
            .map(|parts| parts.join(" "))
            .unwrap_or_else(|| args.to_owned());
        let server = servers
            .iter()
            .find(|server| server["name"].as_str() == Some(&name))
            .or_else(|| {
                name.parse::<usize>()
                    .ok()
                    .and_then(|number| number.checked_sub(1))
                    .and_then(|index| servers.get(index))
            });
        return Ok(Some(match server {
            Some(server) if service.config.remove_server(server)? => "测试服务器已删除。".into(),
            _ => "找不到该测试服务器。".into(),
        }));
    }
    if command == "/install_nexttrace" && !service.config.is_admin(user) {
        return Ok(Some("只有网络测试管理员可以安装 NextTrace。".into()));
    }
    if command == "/install_nexttrace" {
        if service.config.servers().is_empty() {
            return Ok(Some("当前没有配置服务器。".into()));
        }
        return start_session(bot, msg, &service, user, "install", None, 0).await;
    }
    if !service.config.authorized(user) {
        return Ok(Some(format!(
            "对不起，你没有网络测试权限。当前用户 ID：{user}。请管理员使用 /adduser {user} 授权。"
        )));
    }
    {
        let mut limits = service.last_action.lock().await;
        let now = Instant::now();
        let interval = if command == "/ping" { 15 } else { 10 };
        if let Some(last) = limits.get(&user)
            && now.duration_since(*last) < Duration::from_secs(interval)
        {
            return Ok(Some(format!(
                "请等待 {} 秒后再试。",
                interval.saturating_sub(now.duration_since(*last).as_secs())
            )));
        }
        limits.insert(user, now);
    }
    if service.config.servers().is_empty() {
        return Ok(Some("当前没有配置可用的服务器，请联系管理员。".into()));
    }
    if command == "/ping" {
        let mut args = args.split_whitespace();
        let target = args.next().map(str::to_owned);
        let count = args
            .next()
            .and_then(|n| n.parse::<usize>().ok())
            .unwrap_or(4)
            .clamp(1, 50);
        start_session(bot, msg, &service, user, "ping", target, count).await
    } else {
        let target = args.split_whitespace().next().map(str::to_owned);
        start_session(bot, msg, &service, user, "nexttrace", target, 0).await
    }
}

async fn start_session(
    bot: &Bot,
    msg: &Message,
    service: &NetworkService,
    user: i64,
    operation: &str,
    target: Option<String>,
    count: usize,
) -> Result<Option<String>> {
    let servers = service.config.servers();
    let (question, keyboard) = if operation == "nexttrace" {
        (
            format!(
                "{}\n请选择追踪模式：",
                target
                    .as_deref()
                    .map(|t| format!("路由追踪目标：{t}"))
                    .unwrap_or_else(|| "请选择路由追踪模式。".into())
            ),
            InlineKeyboardMarkup::new(vec![vec![
                InlineKeyboardButton::callback("ICMP 模式", "nt:mode:icmp"),
                InlineKeyboardButton::callback("TCP 模式", "nt:mode:tcp"),
            ]]),
        )
    } else {
        let mut rows: Vec<_> = servers
            .iter()
            .enumerate()
            .map(|(i, server)| {
                vec![InlineKeyboardButton::callback(
                    server["name"].as_str().unwrap_or("服务器").to_owned(),
                    format!("nt:server:{i}"),
                )]
            })
            .collect();
        rows.push(vec![InlineKeyboardButton::callback("取消", "nt:cancel")]);
        (
            format!(
                "{}{}",
                target
                    .as_deref()
                    .map(|t| format!("Ping 目标：{t}（{count} 次）\n"))
                    .unwrap_or_default(),
                if operation == "remove" {
                    "请选择要删除的服务器。"
                } else {
                    "请选择测试服务器。"
                },
            ),
            InlineKeyboardMarkup::new(rows),
        )
    };
    let sent = bot
        .send_message(msg.chat.id, question)
        .reply_markup(keyboard)
        .await?;
    service.sessions.lock().await.insert(
        user,
        SessionState {
            chat: Some(msg.chat.id),
            prompt: Some(sent.id),
            operation: operation.into(),
            target,
            mode: None,
            server: None,
            ping_count: count,
            awaiting_target: false,
            draft: Vec::new(),
            removal_choices: if operation == "remove" {
                servers
            } else {
                Vec::new()
            },
        },
    );
    Ok(Some("__handled__".into()))
}

pub async fn callback(bot: &Bot, query: &CallbackQuery, state: &State) -> Result<bool> {
    let Some(data) = query.data.as_deref().and_then(|s| s.strip_prefix("nt:")) else {
        return Ok(false);
    };
    let user = query.from.id.0 as i64;
    let mut service = state.network.lock().await;
    if !service.config.authorized(user) {
        bot.answer_callback_query(query.id.clone())
            .text("没有网络测试权限")
            .await?;
        return Ok(true);
    }
    let servers = service.config.servers();
    let session_store = service.sessions.clone();
    let mut sessions = session_store.lock().await;
    let Some(session) = sessions.get_mut(&user) else {
        bot.answer_callback_query(query.id.clone())
            .text("测试会话已过期，请重新开始。")
            .await?;
        return Ok(true);
    };
    let chat = query.message.as_ref().map(|message| message.chat().id);
    if chat != session.chat
        || (matches!(session.operation.as_str(), "install" | "remove")
            && !service.config.is_admin(user))
    {
        bot.answer_callback_query(query.id.clone())
            .text("请在发起操作的聊天中操作。")
            .await?;
        return Ok(true);
    }
    if matches!(session.operation.as_str(), "remove" | "install")
        && query.message.as_ref().map(|message| message.id()) != session.prompt
    {
        bot.answer_callback_query(query.id.clone())
            .text("操作已过期，请重新开始。")
            .await?;
        return Ok(true);
    }
    if data == "cancel" {
        sessions.remove(&user);
        bot.answer_callback_query(query.id.clone())
            .text("操作已取消。")
            .await?;
        return Ok(true);
    }
    if session.operation == "remove" {
        let chosen = data
            .strip_prefix("server:")
            .and_then(|value| value.parse::<usize>().ok())
            .and_then(|index| session.removal_choices.get(index));
        let removed = if let Some(server) = chosen {
            service.config.remove_server(server)?
        } else {
            false
        };
        sessions.remove(&user);
        bot.answer_callback_query(query.id.clone()).await?;
        if let Some(chat) = chat {
            bot.send_message(
                chat,
                if removed {
                    "测试服务器已删除。"
                } else {
                    "服务器列表已变化，请重新发送 /rmserver。"
                },
            )
            .await?;
        }
        return Ok(true);
    }
    let launch = if let Some(index) = data
        .strip_prefix("server:")
        .and_then(|s| s.parse::<usize>().ok())
    {
        let Some(server) = servers.get(index).cloned() else {
            bot.answer_callback_query(query.id.clone())
                .text("服务器不存在")
                .await?;
            return Ok(true);
        };
        session.server = Some(index);
        if session.operation == "install" {
            Some((server, String::new(), 0, "install".to_string()))
        } else if let Some(target) = session.target.clone() {
            Some((server, target, session.ping_count, "ping".to_string()))
        } else {
            session.awaiting_target = true;
            bot.answer_callback_query(query.id.clone())
                .text("请输入测试目标域名或 IP。")
                .await?;
            return Ok(true);
        }
    } else if let Some(mode) = data.strip_prefix("mode:") {
        session.mode = Some(mode.to_string());
        if session.operation == "install" {
            session.server = None;
            None
        } else if session.target.is_some() {
            let keyboard = InlineKeyboardMarkup::new(
                servers
                    .iter()
                    .enumerate()
                    .map(|(i, s)| {
                        vec![InlineKeyboardButton::callback(
                            s["name"].as_str().unwrap_or("server").to_string(),
                            format!("nt:trace_server:{i}:{mode}"),
                        )]
                    })
                    .collect::<Vec<_>>(),
            );
            bot.answer_callback_query(query.id.clone()).await?;
            if let Some(message) = query.message.as_ref() {
                bot.send_message(message.chat().id, "请选择路由追踪服务器：")
                    .reply_markup(keyboard)
                    .await?;
            }
            return Ok(true);
        } else {
            session.awaiting_target = true;
            bot.answer_callback_query(query.id.clone())
                .text("请发送路由追踪目标域名或 IP。")
                .await?;
            return Ok(true);
        }
    } else if let Some(rest) = data.strip_prefix("trace_server:") {
        let mut p = rest.split(':');
        let index = p.next().and_then(|x| x.parse::<usize>().ok());
        let mode = p.next().unwrap_or("icmp").to_string();
        let Some(server) = index.and_then(|i| servers.get(i)).cloned() else {
            bot.answer_callback_query(query.id.clone())
                .text("服务器不存在")
                .await?;
            return Ok(true);
        };
        session.server = index;
        session.mode = Some(mode.clone());
        if let Some(target) = session.target.clone() {
            if target.parse::<std::net::IpAddr>().is_ok() {
                Some((server, target, 0, format!("{mode}:direct")))
            } else {
                let keyboard = InlineKeyboardMarkup::new(vec![vec![
                    InlineKeyboardButton::callback("IPv4", "nt:ip:IPv4"),
                    InlineKeyboardButton::callback("IPv6", "nt:ip:IPv6"),
                ]]);
                bot.answer_callback_query(query.id.clone()).await?;
                if let Some(message) = query.message.as_ref() {
                    bot.send_message(
                        message.chat().id,
                        format!("目标：{target}\n请选择 IP 协议类型："),
                    )
                    .reply_markup(keyboard)
                    .await?;
                }
                return Ok(true);
            }
        } else {
            session.awaiting_target = true;
            bot.answer_callback_query(query.id.clone())
                .text("请发送路由追踪目标域名或 IP。")
                .await?;
            return Ok(true);
        }
    } else if let Some(ip_type) = data.strip_prefix("ip:") {
        let Some(index) = session.server else {
            bot.answer_callback_query(query.id.clone())
                .text("测试会话已过期。")
                .await?;
            return Ok(true);
        };
        let Some(server) = servers.get(index).cloned() else {
            bot.answer_callback_query(query.id.clone())
                .text("服务器不存在。")
                .await?;
            return Ok(true);
        };
        let Some(target) = session.target.clone() else {
            bot.answer_callback_query(query.id.clone())
                .text("测试目标已丢失。")
                .await?;
            return Ok(true);
        };
        Some((
            server,
            target,
            0,
            format!("{}:{ip_type}", session.mode.as_deref().unwrap_or("icmp")),
        ))
    } else {
        None
    };
    if let Some((server, target, count, mode)) = launch {
        sessions.remove(&user);
        bot.answer_callback_query(query.id.clone()).await?;
        let chat = query
            .message
            .as_ref()
            .map(|m| m.chat().id)
            .unwrap_or(ChatId(user));
        let bot = bot.clone();
        tokio::spawn(async move {
            let progress = bot.send_message(chat, "正在连接测试服务器……").await.ok();
            let result = run_test(&server, &target, count, &mode)
                .await
                .unwrap_or_else(|e| format!("网络测试失败：{e}"));
            if let Some(progress) = progress {
                let _ = bot.edit_message_text(chat, progress.id, result).await;
            } else {
                let _ = bot.send_message(chat, result).await;
            }
        });
        return Ok(true);
    }
    if data.starts_with("server:") {
        let keyboard = InlineKeyboardMarkup::new(
            servers
                .iter()
                .enumerate()
                .map(|(i, s)| {
                    vec![InlineKeyboardButton::callback(
                        s["name"].as_str().unwrap_or("server").to_string(),
                        format!("nt:server:{i}"),
                    )]
                })
                .collect::<Vec<_>>(),
        );
        bot.answer_callback_query(query.id.clone()).await?;
        if let Some(m) = query.message.as_ref() {
            bot.send_message(m.chat().id, "请选择测试服务器：")
                .reply_markup(keyboard)
                .await?;
        }
        return Ok(true);
    }
    bot.answer_callback_query(query.id.clone())
        .text("请重新选择操作。")
        .await?;
    Ok(true)
}

pub async fn handle_message(
    bot: &Bot,
    msg: &Message,
    state: &State,
    user: i64,
    text: &str,
) -> Result<bool> {
    let mut service = state.network.lock().await;
    let session_store = service.sessions.clone();
    let mut sessions = session_store.lock().await;
    let Some(session) = sessions.get_mut(&user) else {
        return Ok(false);
    };
    if !session.awaiting_target
        || session.chat != Some(msg.chat.id)
        || !service.config.authorized(user)
    {
        return Ok(false);
    }
    if session.operation == "addserver" {
        if !service.config.is_admin(user) {
            sessions.remove(&user);
            return Ok(false);
        }
        let input = text.trim();
        let invalid = match session.draft.len() {
            1 if !valid_target(input) => Some("请输入有效的 SSH 主机名或 IP 地址。"),
            2 if server_port(input).is_none() => Some("请输入 1–65535 之间的 SSH 端口号。"),
            _ if input.is_empty() => Some("内容不能为空，请重新输入。"),
            _ => None,
        };
        if let Some(notice) = invalid {
            bot.send_message(msg.chat.id, notice).await?;
            return Ok(true);
        }
        session.draft.push(input.to_owned());
        let prompts = [
            "请输入 SSH 主机名或 IP 地址。",
            "请输入 SSH 端口号。",
            "请输入 SSH 用户名。",
            "请输入 SSH 密码。",
        ];
        if session.draft.len() < 5 {
            let index = session.draft.len() - 1;
            let prompt = prompts[index];
            bot.send_message(msg.chat.id, prompt).await?;
            return Ok(true);
        }
        let draft = session.draft.clone();
        let port = server_port(&draft[2]).context("invalid stored port in server setup")?;
        let server = json!({"name":draft[0],"host":draft[1],"port":port,"username":draft[3],"password":draft[4]});
        service.config.data["SERVERS"]
            .as_array_mut()
            .unwrap()
            .push(server);
        service.config.save()?;
        sessions.remove(&user);
        let _ = bot.delete_message(msg.chat.id, msg.id).await;
        bot.send_message(msg.chat.id, "测试服务器已添加并保存。")
            .await?;
        return Ok(true);
    }
    let target = text.trim();
    if !valid_target(target) {
        bot.send_message(msg.chat.id, "目标格式无效，请输入域名或 IP 地址。")
            .await?;
        return Ok(true);
    }
    session.target = Some(target.to_owned());
    session.awaiting_target = false;
    if let Some(index) = session.server {
        if let Some(server) = service.config.servers().get(index).cloned() {
            let mode = session.mode.clone().unwrap_or_else(|| "icmp".into());
            let count = session.ping_count;
            let target = target.to_owned();
            if session.operation == "install" {
                sessions.remove(&user);
                let bot = bot.clone();
                let chat = msg.chat.id;
                tokio::spawn(async move {
                    let answer = run_test(&server, "", 0, "install")
                        .await
                        .unwrap_or_else(|e| format!("NextTrace 安装失败：{e}"));
                    let _ = bot.send_message(chat, answer).await;
                });
                return Ok(true);
            }
            sessions.remove(&user);
            let bot = bot.clone();
            let chat = msg.chat.id;
            tokio::spawn(async move {
                let progress = bot.send_message(chat, "正在连接测试服务器……").await.ok();
                let result = run_test(&server, &target, count, &mode)
                    .await
                    .unwrap_or_else(|e| format!("网络测试失败：{e}"));
                if let Some(p) = progress {
                    let _ = bot.edit_message_text(chat, p.id, result).await;
                } else {
                    let _ = bot.send_message(chat, result).await;
                }
            });
        }
    } else if session.operation == "nexttrace" {
        let servers = service.config.servers();
        let keyboard = InlineKeyboardMarkup::new(
            servers
                .iter()
                .enumerate()
                .map(|(i, s)| {
                    vec![InlineKeyboardButton::callback(
                        s["name"].as_str().unwrap_or("server").to_string(),
                        format!(
                            "nt:trace_server:{i}:{}",
                            session.mode.as_deref().unwrap_or("icmp")
                        ),
                    )]
                })
                .collect::<Vec<_>>(),
        );
        bot.send_message(msg.chat.id, "请先选择路由追踪服务器：")
            .reply_markup(keyboard)
            .await?;
    }
    Ok(true)
}

fn server_fields(args: &str) -> Vec<String> {
    let delimited = args.split('|').map(str::trim).collect::<Vec<_>>();
    if delimited.len() == 5 {
        return delimited.into_iter().map(str::to_owned).collect();
    }
    shlex::split(args).unwrap_or_default()
}

fn server_port(value: &str) -> Option<u16> {
    value.parse::<u16>().ok().filter(|port| *port != 0)
}

fn valid_target(target: &str) -> bool {
    if target.is_empty() || target.len() > 253 {
        return false;
    }
    if target.parse::<std::net::IpAddr>().is_ok() {
        return true;
    }
    target.split('.').all(|label| {
        !label.is_empty()
            && label.len() <= 63
            && label.chars().all(|c| c.is_ascii_alphanumeric() || c == '-')
            && label.starts_with(|c: char| c.is_ascii_alphanumeric())
            && label.ends_with(|c: char| c.is_ascii_alphanumeric())
    })
}
fn shell_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\"'\"'"))
}
async fn run_test(server: &Value, target: &str, count: usize, mode: &str) -> Result<String> {
    let server = server.clone();
    let target = target.to_owned();
    let mode = mode.to_owned();
    tokio::task::spawn_blocking(move || {
        let host = server["host"].as_str().context("server host missing")?;
        let port = server["port"].as_u64().unwrap_or(22) as u16;
        let username = server["username"]
            .as_str()
            .context("server username missing")?;
        let password = server["password"].as_str().unwrap_or("");
        let name = server["name"].as_str().unwrap_or(host);
        let command = if mode == "install" {
            "curl -fsSL https://nxtrace.org/nt | bash".to_string()
        } else if count > 0 {
            anyhow::ensure!(valid_target(&target), "请输入有效的测试域名或 IP 地址");
            format!("ping -c {} -- {}", count.min(50), shell_quote(&target))
        } else {
            nexttrace_command(&target, &mode)?
        };
        let output = ssh_exec(
            host,
            port,
            username,
            password,
            &command,
            if mode == "install" {
                90
            } else if count > 0 {
                25
            } else {
                60
            },
        )?;
        Ok::<_, anyhow::Error>(if mode == "install" {
            if output.contains("一切准备就绪") {
                "NextTrace 安装成功！".to_string()
            } else {
                format!("安装命令已执行，返回输出：\n{output}")
            }
        } else if count > 0 {
            format!("服务器：{name}\n目标：{target}\n\n{}", parse_ping(&output))
        } else {
            format_nexttrace(&output, name, &target, &mode)
        })
    })
    .await?
}

fn nexttrace_command(target: &str, mode: &str) -> Result<String> {
    anyhow::ensure!(valid_target(target), "请输入有效的测试域名或 IP 地址");
    let (transport, family) = mode.split_once(':').unwrap_or((mode, "direct"));
    let family = match family {
        "IPv4" => " -4",
        "IPv6" => " -6",
        "direct" => "",
        _ => anyhow::bail!("未知 IP 协议类型"),
    };
    let transport = match transport {
        "icmp" => "",
        "tcp" => " --tcp",
        _ => anyhow::bail!("未知路由追踪模式"),
    };
    Ok(format!(
        "nexttrace{family}{transport} {}",
        shell_quote(target)
    ))
}

fn connect_ssh(host: &str, port: u16) -> Result<TcpStream> {
    let addresses = (host, port).to_socket_addrs()?;
    let deadline = Instant::now() + Duration::from_secs(8);
    let mut last_error = None;
    for address in addresses {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            break;
        }
        match TcpStream::connect_timeout(&address, remaining) {
            Ok(stream) => return Ok(stream),
            Err(error) => last_error = Some(error),
        }
    }
    Err(last_error
        .map(anyhow::Error::from)
        .unwrap_or_else(|| anyhow::anyhow!("无法连接到 SSH 服务器 {host}:{port}")))
}
fn ssh_exec(
    host: &str,
    port: u16,
    user: &str,
    password: &str,
    command: &str,
    timeout_secs: u64,
) -> Result<String> {
    let tcp = connect_ssh(host, port)?;
    tcp.set_read_timeout(Some(Duration::from_secs(timeout_secs)))?;
    tcp.set_write_timeout(Some(Duration::from_secs(8)))?;
    let mut session = SshSession::new()?;
    session.set_tcp_stream(tcp);
    session.handshake()?;
    let known_path = Path::new("./data/ssh_known_hosts");
    let mut known = session.known_hosts()?;
    if known_path.exists() {
        known.read_file(known_path, ssh2::KnownHostFileKind::OpenSSH)?;
    }
    let (host_key, host_key_type) = session
        .host_key()
        .context("SSH server did not provide a host key")?;
    match known.check_port(host, port, host_key) {
        ssh2::CheckResult::Match => {}
        ssh2::CheckResult::Mismatch => anyhow::bail!(
            "SSH host key changed for {host}:{port}; check for a man-in-the-middle attack"
        ),
        ssh2::CheckResult::Failure => {
            anyhow::bail!("could not verify SSH host key for {host}:{port}")
        }
        ssh2::CheckResult::NotFound => {
            let label = if port == 22 {
                host.to_string()
            } else {
                format!("[{host}]:{port}")
            };
            known.add(&label, host_key, "first connection", host_key_type.into())?;
            if let Some(parent) = known_path.parent() {
                std::fs::create_dir_all(parent)?;
            }
            known.write_file(known_path, ssh2::KnownHostFileKind::OpenSSH)?;
        }
    }
    session.userauth_password(user, password)?;
    anyhow::ensure!(session.authenticated(), "SSH authentication failed");
    let mut channel = session.channel_session()?;
    channel.exec(command)?;
    let mut output = String::new();
    channel.read_to_string(&mut output)?;
    let mut error = String::new();
    channel.stderr().read_to_string(&mut error)?;
    channel.wait_close()?;
    if channel.exit_status()? != 0 {
        anyhow::bail!("{}", if error.is_empty() { output } else { error })
    }
    Ok(output)
}
fn parse_ping(text: &str) -> String {
    text.lines()
        .filter(|line| {
            line.contains("packets transmitted")
                || line.contains("packet loss")
                || line.contains("rtt min/avg/max")
                || line.contains("round-trip min/avg/max")
        })
        .collect::<Vec<_>>()
        .join("\n")
        .pipe_or(text)
}
trait PipeOr {
    fn pipe_or(self, fallback: &str) -> String;
}
impl PipeOr for String {
    fn pipe_or(self, fallback: &str) -> String {
        if self.is_empty() {
            fallback.to_string()
        } else {
            self
        }
    }
}
fn format_nexttrace(text: &str, server: &str, target: &str, mode: &str) -> String {
    format!(
        "【NextTrace 路由追踪结果】\n节点：{server}\n目标：{target}\n执行模式：{mode}\n\n{text}"
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rejects_shell_injection_in_targets() {
        assert!(!valid_target("example.com; rm -rf /"));
        assert!(valid_target("example.com"));
        assert!(valid_target("192.0.2.1"));
    }
    #[test]
    fn shell_quote_escapes_single_quotes() {
        assert_eq!(shell_quote("a'b"), "'a'\"'\"'b'");
    }

    #[test]
    fn nexttrace_uses_the_selected_transport_and_address_family() {
        assert_eq!(
            nexttrace_command("example.com", "tcp:IPv6").unwrap(),
            "nexttrace -6 --tcp 'example.com'"
        );
        assert_eq!(
            nexttrace_command("example.com", "icmp:IPv4").unwrap(),
            "nexttrace -4 'example.com'"
        );
        assert_eq!(
            nexttrace_command("2001:db8::1", "tcp:direct").unwrap(),
            "nexttrace --tcp '2001:db8::1'"
        );
    }

    #[test]
    fn ssh_tcp_connection_accepts_a_configured_hostname() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        assert_eq!(
            connect_ssh("localhost", address.port())
                .unwrap()
                .peer_addr()
                .unwrap(),
            address
        );
    }
}
