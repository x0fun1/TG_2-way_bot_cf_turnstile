use crate::bot::State;
use anyhow::{Context, Result};
use quick_xml::{Reader, events::Event};
use serde_json::{Value, json};
use std::{
    collections::VecDeque,
    path::Path,
    sync::{Arc, OnceLock},
    time::Duration,
};
use teloxide::{
    prelude::*,
    types::{LinkPreviewOptions, ParseMode},
};
use tokio::sync::Mutex;
use tokio::task::JoinSet;

const RSS_FETCH_CONCURRENCY: usize = 8;
const ENTRIES_PER_POLL: usize = 5;
type PollJob = (String, String, Value, Option<String>, bool);
type FetchResult = (
    String,
    String,
    Value,
    Option<String>,
    bool,
    Result<ParsedFeed>,
);

fn spawn_fetch(tasks: &mut JoinSet<FetchResult>, job: PollJob) {
    tasks.spawn(async move {
        let (chat, url, config, footer, preview) = job;
        let result = fetch(&url).await;
        (chat, url, config, footer, preview, result)
    });
}

#[derive(Clone)]
pub struct RssService {
    pub settings: Value,
    pub subscriptions: Value,
    data_path: String,
    settings_path: String,
}
#[derive(Debug, Clone, Default)]
struct FeedEntry {
    id: String,
    title: String,
    link: String,
    summary: String,
}
#[derive(Debug, Default)]
struct ParsedFeed {
    title: String,
    entries: Vec<FeedEntry>,
}

impl RssService {
    pub fn load(config: &crate::config::Config) -> Self {
        let settings_path = "./data/rss_settings.json".to_string();
        let mut settings = std::fs::read_to_string(&settings_path)
            .ok()
            .and_then(|s| serde_json::from_str::<Value>(&s).ok())
            .filter(Value::is_object)
            .unwrap_or_else(|| json!({}));
        settings
            .as_object_mut()
            .unwrap()
            .entry("enabled")
            .or_insert(json!(config.rss_enabled));
        settings
            .as_object_mut()
            .unwrap()
            .entry("data_file")
            .or_insert(json!(config.rss_data_file));
        settings
            .as_object_mut()
            .unwrap()
            .entry("check_interval")
            .or_insert(json!(config.rss_check_interval));
        settings
            .as_object_mut()
            .unwrap()
            .entry("authorized_users")
            .or_insert(json!(config.rss_authorized_user_ids));
        let data_path = settings
            .get("data_file")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .unwrap_or(&config.rss_data_file)
            .to_string();
        let subscriptions = std::fs::read_to_string(&data_path)
            .ok()
            .and_then(|s| serde_json::from_str::<Value>(&s).ok())
            .filter(Value::is_object)
            .unwrap_or_else(|| json!({}));
        Self {
            settings,
            subscriptions,
            data_path,
            settings_path,
        }
    }
    pub fn enabled(&self) -> bool {
        self.settings
            .get("enabled")
            .and_then(Value::as_bool)
            .unwrap_or(false)
    }
    pub fn interval(&self) -> u64 {
        self.settings
            .get("check_interval")
            .and_then(Value::as_u64)
            .unwrap_or(300)
            .max(30)
    }
    pub fn authorized(&self, user: i64, admins: &[i64]) -> bool {
        admins.contains(&user)
            || self
                .settings
                .get("authorized_users")
                .and_then(Value::as_array)
                .is_some_and(|v| v.iter().any(|x| x.as_i64() == Some(user)))
    }
    pub fn save_settings(&self) -> Result<()> {
        write_json(&self.settings_path, &self.settings)
    }
    pub fn save_subscriptions(&self) -> Result<()> {
        write_json(&self.data_path, &self.subscriptions)
    }
    pub(crate) fn set_enabled(&mut self, enabled: bool) -> Result<()> {
        let mut settings = self.settings.clone();
        settings["enabled"] = json!(enabled);
        write_json(&self.settings_path, &settings)?;
        self.settings = settings;
        Ok(())
    }
    pub(crate) fn remove_subscription(
        &mut self,
        owner: &str,
        url: &str,
        keyword: Option<&str>,
    ) -> Result<bool> {
        let mut updated = self.subscriptions.clone();
        let Some(feeds) = updated
            .get_mut(owner)
            .and_then(|user| user.get_mut("rss_feeds"))
            .and_then(Value::as_object_mut)
        else {
            return Ok(false);
        };
        let changed = if let Some(keyword) = keyword {
            let Some(words) = feeds
                .get_mut(url)
                .and_then(|feed| feed.get_mut("keywords"))
                .and_then(Value::as_array_mut)
            else {
                return Ok(false);
            };
            let before = words.len();
            words.retain(|word| word.as_str() != Some(keyword));
            words.len() != before
        } else {
            feeds.remove(url).is_some()
        };
        if changed {
            let remove_owner = keyword.is_none() && feeds.is_empty();
            if remove_owner {
                updated.as_object_mut().unwrap().remove(owner);
            }
            write_json(&self.data_path, &updated)?;
            self.subscriptions = updated;
        }
        Ok(changed)
    }
}
fn write_json(path: &str, value: &Value) -> Result<()> {
    if let Some(parent) = Path::new(path)
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
    {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::write(path, serde_json::to_vec_pretty(value)?)?;
    Ok(())
}

pub async fn command(
    bot: &Bot,
    msg: &Message,
    state: &State,
    user_id: i64,
    text: &str,
) -> Result<bool> {
    let trimmed = text.trim();
    let split = trimmed.find(char::is_whitespace).unwrap_or(trimmed.len());
    let command = &trimmed[..split];
    let args = trimmed[split..].trim();
    if command.split('@').next().unwrap_or("") == "/rss" {
        if !state.config.admin_ids.contains(&user_id) {
            bot.send_message(
                msg.chat.id,
                "只有管理员可以管理 RSS 功能开关。\n/rss_enable 开启轮询\n/rss_disable 关闭轮询",
            )
            .await?;
            return Ok(true);
        }
        let rss = state.rss.lock().await;
        let enabled = rss.enabled();
        bot.send_message(
            msg.chat.id,
            format!(
                "RSS 当前{}，轮询间隔 {} 秒。使用 /rss_enable 或 /rss_disable 切换。",
                if enabled { "开启" } else { "关闭" },
                rss.interval()
            ),
        )
        .await?;
        return Ok(true);
    }
    if !command.split('@').next().unwrap_or("").starts_with("/rss_") {
        return Ok(false);
    }
    let command = command.split('@').next().unwrap_or("");
    let mut rss = state.rss.lock().await;
    if command == "/rss_interval" {
        if !state.config.admin_ids.contains(&user_id) {
            bot.send_message(msg.chat.id, "只有管理员可以修改 RSS 检查间隔。")
                .await?;
            return Ok(true);
        }
        let Some(seconds) = args.parse::<u64>().ok().filter(|s| *s >= 30) else {
            bot.send_message(msg.chat.id, "用法：/rss_interval <秒数>（最少 30 秒）")
                .await?;
            return Ok(true);
        };
        rss.settings["check_interval"] = json!(seconds);
        rss.save_settings()?;
        bot.send_message(msg.chat.id, format!("RSS 检查间隔已设为 {seconds} 秒。"))
            .await?;
        return Ok(true);
    }
    if command == "/rss_enable" || command == "/rss_disable" {
        if !state.config.admin_ids.contains(&user_id) {
            bot.send_message(msg.chat.id, "只有管理员可以切换 RSS。")
                .await?;
            return Ok(true);
        }
        rss.set_enabled(command == "/rss_enable")?;
        bot.send_message(
            msg.chat.id,
            if command == "/rss_enable" {
                "RSS 订阅轮询已开启。"
            } else {
                "RSS 订阅轮询已关闭。"
            },
        )
        .await?;
        return Ok(true);
    }
    if command == "/rss_add_user" || command == "/rss_rm_user" {
        if !state.config.admin_ids.contains(&user_id) {
            bot.send_message(msg.chat.id, "只有管理员可以管理 RSS 授权用户。")
                .await?;
            return Ok(true);
        }
        let Some(id) = args.trim().parse::<i64>().ok() else {
            bot.send_message(msg.chat.id, "请提供有效的 user_id。")
                .await?;
            return Ok(true);
        };
        let users = rss
            .settings
            .as_object_mut()
            .unwrap()
            .entry("authorized_users")
            .or_insert(json!([]));
        let list = users
            .as_array_mut()
            .context("RSS authorized_users 必须是数组")?;
        if command == "/rss_add_user" {
            if !list.iter().any(|x| x.as_i64() == Some(id)) {
                list.push(json!(id));
                bot.send_message(msg.chat.id, format!("已授权用户 {id} 使用 RSS。"))
                    .await?;
            } else {
                bot.send_message(msg.chat.id, "该用户已获授权。").await?;
            }
        } else {
            let before = list.len();
            list.retain(|x| x.as_i64() != Some(id));
            bot.send_message(
                msg.chat.id,
                if list.len() < before {
                    "RSS 授权已移除。"
                } else {
                    "该用户不在 RSS 授权列表中。"
                },
            )
            .await?;
        }
        rss.save_settings()?;
        return Ok(true);
    }
    if !rss.authorized(user_id, &state.config.admin_ids) {
        bot.send_message(msg.chat.id, "抱歉，RSS 功能仅向管理员或已授权用户开放。")
            .await?;
        return Ok(true);
    }
    if !rss.enabled() {
        bot.send_message(msg.chat.id, "RSS 功能当前已关闭，请联系管理员开启。")
            .await?;
        return Ok(true);
    }
    let chat_id = msg.chat.id.0.to_string();
    if command == "/rss_add" {
        let url = args.split_whitespace().next().unwrap_or("");
        if !valid_http_url(url) {
            bot.send_message(msg.chat.id, "请输入有效的 HTTP 或 HTTPS RSS 链接。")
                .await?;
            return Ok(true);
        }
        let fetched = fetch(url).await;
        let title = fetched
            .as_ref()
            .ok()
            .and_then(|f| (!f.title.is_empty()).then(|| f.title.clone()))
            .unwrap_or_else(|| "未知标题".into());
        let root = rss.subscriptions.as_object_mut().unwrap();
        let user = root.entry(chat_id).or_insert_with(
            || json!({"rss_feeds":{},"custom_footer":null,"link_preview_enabled":true}),
        );
        let feeds = user
            .as_object_mut()
            .unwrap()
            .entry("rss_feeds")
            .or_insert(json!({}));
        let feeds = feeds.as_object_mut().unwrap();
        if feeds.contains_key(url) {
            bot.send_message(msg.chat.id, "这个订阅源已经存在。")
                .await?;
            return Ok(true);
        }
        feeds.insert(
            url.into(),
            json!({"title":title,"keywords":[],"last_entry_id":null}),
        );
        rss.save_subscriptions()?;
        bot.send_message(
            msg.chat.id,
            format!("订阅源「{title}」已添加。首次检查只记录最新条目，不会推送历史消息。"),
        )
        .await?;
        return Ok(true);
    }
    let feeds = rss
        .subscriptions
        .get(&chat_id)
        .and_then(|u| u.get("rss_feeds"))
        .and_then(Value::as_object);
    if command == "/rss_list" {
        let body = feeds
            .map(|f| {
                let mut keys = f.keys().collect::<Vec<_>>();
                keys.sort_unstable();
                keys.into_iter()
                    .enumerate()
                    .map(|(i, url)| {
                        let v = &f[url];
                        format!(
                            "{}. {} — {}{}",
                            i + 1,
                            v.get("title").and_then(Value::as_str).unwrap_or("N/A"),
                            url,
                            v.get("keywords")
                                .and_then(Value::as_array)
                                .filter(|a| !a.is_empty())
                                .map(|a| format!(
                                    " (关键词: {})",
                                    a.iter()
                                        .filter_map(Value::as_str)
                                        .collect::<Vec<_>>()
                                        .join(", ")
                                ))
                                .unwrap_or_default()
                        )
                    })
                    .collect::<Vec<_>>()
                    .join("\n")
            })
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "您还没有 RSS 订阅。使用 /rss_add <链接> 添加。".into());
        bot.send_message(msg.chat.id, body).await?;
        return Ok(true);
    }
    if command == "/rss_setfooter" || command == "/rss_togglepreview" {
        let root = rss.subscriptions.as_object_mut().unwrap();
        let user = root.entry(chat_id).or_insert_with(
            || json!({"rss_feeds":{},"custom_footer":null,"link_preview_enabled":true}),
        );
        if command == "/rss_setfooter" {
            user["custom_footer"] = if args.trim().is_empty() {
                Value::Null
            } else {
                json!(args.trim())
            };
            bot.send_message(
                msg.chat.id,
                if args.trim().is_empty() {
                    "自定义页脚已清除。".to_string()
                } else {
                    "自定义页脚已更新。".to_string()
                },
            )
            .await?;
        } else {
            let current = user
                .get("link_preview_enabled")
                .and_then(Value::as_bool)
                .unwrap_or(true);
            user["link_preview_enabled"] = json!(!current);
            bot.send_message(
                msg.chat.id,
                format!("RSS 链接预览已{}。", if !current { "开启" } else { "关闭" }),
            )
            .await?;
        }
        rss.save_subscriptions()?;
        return Ok(true);
    }
    if command == "/rss_remove"
        || command == "/rss_addkeyword"
        || command == "/rss_removekeyword"
        || command == "/rss_listkeywords"
        || command == "/rss_removeallkeywords"
    {
        let mut pieces = args.trim().splitn(2, char::is_whitespace);
        let identifier = pieces.next().unwrap_or("");
        let keyword = pieces.next().unwrap_or("").trim();
        let feeds = rss
            .subscriptions
            .get(&chat_id)
            .and_then(|u| u.get("rss_feeds"))
            .and_then(Value::as_object);
        let key = feeds.and_then(|f| resolve_feed(f, identifier));
        let Some(key) = key else {
            bot.send_message(msg.chat.id, "找不到该订阅源；请先使用 /rss_list 查看订阅。")
                .await?;
            return Ok(true);
        };
        if command == "/rss_remove" {
            let feeds = rss.subscriptions[&chat_id]["rss_feeds"]
                .as_object_mut()
                .unwrap();
            let title = feeds
                .get(&key)
                .and_then(|v| v.get("title"))
                .and_then(Value::as_str)
                .unwrap_or(&key)
                .to_string();
            feeds.remove(&key);
            rss.save_subscriptions()?;
            bot.send_message(msg.chat.id, format!("订阅源「{title}」已移除。"))
                .await?;
            return Ok(true);
        }
        if command == "/rss_listkeywords" {
            let words = rss.subscriptions[&chat_id]["rss_feeds"][&key]
                .get("keywords")
                .and_then(Value::as_array)
                .map(|a| {
                    a.iter()
                        .filter_map(Value::as_str)
                        .collect::<Vec<_>>()
                        .join("\n- ")
                })
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| "未设置关键词，将发送所有新条目。".into());
            bot.send_message(
                msg.chat.id,
                if words.starts_with("未设置") {
                    words
                } else {
                    format!("关键词：\n- {words}")
                },
            )
            .await?;
            return Ok(true);
        }
        let words = rss.subscriptions[&chat_id]["rss_feeds"][&key]["keywords"]
            .as_array_mut()
            .context("keywords 必须是数组")?;
        if command == "/rss_removeallkeywords" {
            words.clear();
            bot.send_message(msg.chat.id, "已清除所有关键词。").await?;
        } else if keyword.is_empty() {
            bot.send_message(msg.chat.id, "请提供关键词。").await?;
        } else if command == "/rss_addkeyword" {
            if !words
                .iter()
                .any(|x| x.as_str().is_some_and(|s| s.eq_ignore_ascii_case(keyword)))
            {
                words.push(json!(keyword.to_lowercase()));
                bot.send_message(msg.chat.id, "关键词已添加。").await?;
            } else {
                bot.send_message(msg.chat.id, "该关键词已经存在。").await?;
            }
        } else {
            let before = words.len();
            words.retain(|x| !x.as_str().is_some_and(|s| s.eq_ignore_ascii_case(keyword)));
            bot.send_message(
                msg.chat.id,
                if words.len() < before {
                    "关键词已移除。"
                } else {
                    "没有找到该关键词。"
                },
            )
            .await?;
        }
        rss.save_subscriptions()?;
        return Ok(true);
    }
    bot.send_message(msg.chat.id,"RSS 命令：/rss_add、/rss_list、/rss_remove、/rss_addkeyword、/rss_removekeyword、/rss_listkeywords、/rss_removeallkeywords、/rss_setfooter、/rss_togglepreview。").await?;
    Ok(true)
}

fn valid_http_url(url: &str) -> bool {
    UrlCheck::valid(url)
}
struct UrlCheck;
impl UrlCheck {
    fn valid(url: &str) -> bool {
        reqwest::Url::parse(url).is_ok_and(|u| u.scheme() == "http" || u.scheme() == "https")
    }
}
fn resolve_feed(feeds: &serde_json::Map<String, Value>, id: &str) -> Option<String> {
    if let Ok(index) = id.parse::<usize>()
        && index > 0
    {
        let mut keys = feeds.keys().collect::<Vec<_>>();
        keys.sort_unstable();
        return keys.get(index - 1).map(|key| (*key).clone());
    }
    feeds.contains_key(id).then(|| id.to_string())
}

async fn fetch(url: &str) -> Result<ParsedFeed> {
    static CLIENT: OnceLock<reqwest::Client> = OnceLock::new();
    let client = CLIENT.get_or_init(|| {
        reqwest::Client::builder()
            .timeout(Duration::from_secs(20))
            .user_agent("TelegramBot-RSS/1.0")
            .build()
            .expect("valid RSS HTTP client configuration")
    });
    let mut last = anyhow::anyhow!("RSS request failed");
    for attempt in 0..3 {
        match client.get(url).send().await {
            Ok(resp) => match resp.error_for_status() {
                Ok(resp) => match resp.text().await {
                    Ok(body) => return parse_feed(&body),
                    Err(e) => last = anyhow::anyhow!(e),
                },
                Err(e) => last = anyhow::anyhow!(e),
            },
            Err(e) => last = anyhow::anyhow!(e),
        }
        if attempt < 2 {
            tokio::time::sleep(Duration::from_secs(1 << attempt)).await
        }
    }
    Err(last)
}
fn parse_feed(xml: &str) -> Result<ParsedFeed> {
    let mut reader = Reader::from_str(xml);
    reader.config_mut().trim_text(true);
    let mut feed = ParsedFeed::default();
    let mut current: Option<FeedEntry> = None;
    let mut field = String::new();
    loop {
        match reader.read_event() {
            Ok(Event::Start(e)) => {
                let name = e.local_name().as_ref().to_ascii_lowercase();
                if name == "item" || name == "entry" {
                    current = Some(FeedEntry::default())
                } else if [
                    "title",
                    "link",
                    "guid",
                    "id",
                    "description",
                    "summary",
                    "content",
                    "encoded",
                ]
                .contains(&name.as_str())
                {
                    field = name.clone();
                    if name == "link"
                        && let Some(entry) = current.as_mut()
                    {
                        for attr in e.attributes().flatten() {
                            if attr.key.local_name().as_ref() == "href" {
                                entry.link = attr
                                    .normalized_value(quick_xml::XmlVersion::Implicit1_0)?
                                    .into_owned();
                                break;
                            }
                        }
                    }
                }
            }
            Ok(Event::Empty(e)) => {
                if e.local_name().as_ref() == "link"
                    && let Some(entry) = current.as_mut()
                {
                    for attr in e.attributes().flatten() {
                        if attr.key.local_name().as_ref() == "href" {
                            entry.link = attr
                                .normalized_value(quick_xml::XmlVersion::Implicit1_0)?
                                .into_owned();
                            break;
                        }
                    }
                }
            }
            Ok(Event::Text(e)) => {
                let decoded = e.xml10_content();
                let value = quick_xml::escape::unescape(&decoded)?.into_owned();
                if let Some(entry) = current.as_mut() {
                    match field.as_str() {
                        "title" => entry.title.push_str(&value),
                        "link" if entry.link.is_empty() => entry.link.push_str(&value),
                        "guid" | "id" if entry.id.is_empty() => entry.id.push_str(&value),
                        "description" | "summary" | "content" | "encoded" => {
                            if !entry.summary.is_empty() {
                                entry.summary.push(' ')
                            }
                            entry.summary.push_str(&value)
                        }
                        _ => {}
                    }
                } else if field == "title" && feed.title.is_empty() {
                    feed.title = value
                }
            }
            Ok(Event::CData(e)) => {
                let value = e.xml10_content().into_owned();
                if let Some(entry) = current.as_mut()
                    && ["description", "summary", "content", "encoded"].contains(&field.as_str())
                {
                    entry.summary.push_str(&value)
                }
            }
            Ok(Event::End(e)) => {
                let name = e.local_name();
                let name = name.as_ref();
                if (name == "item" || name == "entry")
                    && let Some(mut entry) = current.take()
                {
                    if entry.id.is_empty() {
                        entry.id = entry.link.clone()
                    }
                    feed.entries.push(entry)
                }
                field.clear()
            }
            Ok(Event::Eof) => break,
            Err(e) => return Err(e.into()),
            _ => {}
        }
    }
    Ok(feed)
}

pub async fn poll_loop(bot: Bot, rss: Arc<Mutex<RssService>>, _interval: u64) {
    tokio::time::sleep(Duration::from_secs(10)).await;
    loop {
        let enabled = rss.lock().await.enabled();
        if enabled && let Err(error) = poll_once(&bot, &rss).await {
            tracing::warn!(%error,"RSS poll cycle failed")
        }
        let interval = rss.lock().await.interval();
        tokio::time::sleep(Duration::from_secs(interval.max(30))).await
    }
}
async fn poll_once(bot: &Bot, rss: &Arc<Mutex<RssService>>) -> Result<()> {
    let (snapshot, path) = {
        let r = rss.lock().await;
        (r.subscriptions.clone(), r.data_path.clone())
    };
    let Some(users) = snapshot.as_object() else {
        return Ok(());
    };
    let mut updates = Vec::new();
    for (chat_id, user) in users {
        let Some(feeds) = user.get("rss_feeds").and_then(Value::as_object) else {
            continue;
        };
        for (url, config) in feeds {
            updates.push((
                chat_id.clone(),
                url.clone(),
                config.clone(),
                user.get("custom_footer")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
                user.get("link_preview_enabled")
                    .and_then(Value::as_bool)
                    .unwrap_or(true),
            ))
        }
    }
    let mut pending: VecDeque<_> = updates.into();
    let mut tasks = JoinSet::new();
    for _ in 0..RSS_FETCH_CONCURRENCY {
        if let Some(job) = pending.pop_front() {
            spawn_fetch(&mut tasks, job);
        }
    }
    while let Some(result) = tasks.join_next().await {
        if let Some(job) = pending.pop_front() {
            spawn_fetch(&mut tasks, job);
        }
        let Ok((chat, url, config, footer, preview, fetched)) = result else {
            tracing::warn!("RSS fetch task did not finish cleanly");
            continue;
        };
        let Ok(feed) = fetched else {
            tracing::debug!(%url, "RSS fetch failed; keeping the previous entry cursor");
            continue;
        };
        let old = config
            .get("last_entry_id")
            .and_then(Value::as_str)
            .map(str::to_owned);
        if old.is_none() {
            if let Some(latest) = feed.entries.first() {
                set_last_id(rss, &path, &chat, &url, &latest.id).await?
            }
            continue;
        }
        let fresh = new_entries(&feed.entries, old.as_deref().expect("checked RSS cursor"));
        let Some(latest) = fresh.last() else { continue };
        let Ok(chat_id) = chat.parse::<i64>() else {
            continue;
        };
        let chat_id = ChatId(chat_id);
        let keywords: Vec<_> = config
            .get("keywords")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .map(str::to_lowercase)
            .collect();
        let matched: Vec<_> = fresh
            .iter()
            .filter(|entry| {
                let content = format!("{} {}", entry.title, entry.summary).to_lowercase();
                (keywords.is_empty() || keywords.iter().any(|keyword| content.contains(keyword)))
                    && (!entry.title.is_empty() || !entry.link.is_empty())
            })
            .collect();
        let title = config.get("title").and_then(Value::as_str).unwrap_or(&url);
        let mut newest = None;
        let mut send_failed = false;
        for entry in matched.iter().take(ENTRIES_PER_POLL) {
            let label = escape_html(if entry.title.is_empty() {
                &entry.link
            } else {
                &entry.title
            });
            let mut text = format!("<b>{}</b>\n", escape_html(title));
            if valid_http_url(&entry.link) {
                text.push_str(&format!(
                    "<a href=\"{}\">{label}</a>",
                    escape_html(&entry.link)
                ));
            } else {
                text.push_str(&label);
            }
            if let Some(footer) = footer.as_deref().filter(|s| !s.is_empty()) {
                text.push_str(&format!("\n---\n{}", escape_html(footer)))
            }
            let mut request = bot.send_message(chat_id, text).parse_mode(ParseMode::Html);
            if !preview {
                request = request.link_preview_options(LinkPreviewOptions {
                    is_disabled: true,
                    url: None,
                    prefer_small_media: false,
                    prefer_large_media: false,
                    show_above_text: false,
                })
            }
            if let Err(error) = request.await {
                tracing::warn!(%error, "could not send RSS entry; keeping it for the next poll");
                send_failed = true;
                break;
            }
            newest = Some(entry.id.as_str());
        }
        let remaining = matched.len().saturating_sub(ENTRIES_PER_POLL);
        if !send_failed && remaining > 0 {
            let text = format!(
                "<i>{} 还有 {remaining} 条新条目，将在后续轮询推送。</i>",
                escape_html(title)
            );
            let _ = bot
                .send_message(chat_id, text)
                .parse_mode(ParseMode::Html)
                .await;
        }
        if !send_failed && remaining == 0 {
            newest = Some(latest.id.as_str());
        }
        if let Some(id) = newest {
            set_last_id(rss, &path, &chat, &url, id).await?
        }
    }
    Ok(())
}

fn new_entries<'a>(entries: &'a [FeedEntry], previous: &str) -> Vec<&'a FeedEntry> {
    let position = entries.iter().position(|entry| entry.id == previous);
    let limit = position.unwrap_or(entries.len());
    let mut fresh: Vec<_> = entries[..limit]
        .iter()
        .filter(|entry| !entry.id.is_empty())
        .collect();
    if position.is_none() {
        fresh.truncate(ENTRIES_PER_POLL);
    }
    fresh.reverse();
    fresh
}
async fn set_last_id(
    rss: &Arc<Mutex<RssService>>,
    path: &str,
    chat: &str,
    url: &str,
    id: &str,
) -> Result<()> {
    let mut r = rss.lock().await;
    if let Some(feed) = r
        .subscriptions
        .get_mut(chat)
        .and_then(|u| u.get_mut("rss_feeds"))
        .and_then(|v| v.get_mut(url))
    {
        feed["last_entry_id"] = json!(id);
        write_json(path, &r.subscriptions)?
    }
    Ok(())
}
fn escape_html(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

pub fn start_poller(bot: Bot, rss: Arc<Mutex<RssService>>, interval: u64) {
    tokio::spawn(poll_loop(bot, rss, interval));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rss_poll_keeps_older_unread_entries_when_the_saved_cursor_is_present() {
        let entries: Vec<_> = (1..=9)
            .rev()
            .map(|id| FeedEntry {
                id: id.to_string(),
                ..Default::default()
            })
            .collect();
        assert_eq!(
            new_entries(&entries, "1")
                .iter()
                .map(|entry| entry.id.as_str())
                .collect::<Vec<_>>(),
            ["2", "3", "4", "5", "6", "7", "8", "9"]
        );
        assert_eq!(
            new_entries(&entries, "old")
                .iter()
                .map(|entry| entry.id.as_str())
                .collect::<Vec<_>>(),
            ["5", "6", "7", "8", "9"]
        );
    }

    #[test]
    fn parses_rss_and_atom_ids_and_titles() {
        let parsed=parse_feed(r#"<rss><channel><title>News</title><item><guid>id-1</guid><title>Hello</title><link>https://example.com</link><description>Summary</description></item></channel></rss>"#).unwrap();
        assert_eq!(parsed.title, "News");
        assert_eq!(parsed.entries[0].id, "id-1");
        assert_eq!(parsed.entries[0].title, "Hello");
        let atom=parse_feed(r#"<feed xmlns="http://www.w3.org/2005/Atom"><title>Atom feed</title><entry><id>a1</id><title>Item</title><link href="https://example.com/a"/></entry></feed>"#).unwrap();
        assert_eq!(atom.entries[0].link, "https://example.com/a");
    }

    #[test]
    fn rss_numeric_identifiers_use_the_same_stable_order_as_the_list() {
        let feeds = serde_json::from_value::<Value>(json!({
            "https://z.example/feed": {"title":"Z"},
            "https://a.example/feed": {"title":"A"}
        }))
        .unwrap();
        let feeds = feeds.as_object().unwrap();
        assert_eq!(
            resolve_feed(feeds, "1").as_deref(),
            Some("https://a.example/feed")
        );
        assert_eq!(
            resolve_feed(feeds, "2").as_deref(),
            Some("https://z.example/feed")
        );
    }

    #[test]
    fn administrative_removal_preserves_other_subscriptions_and_persists() {
        let directory =
            std::env::temp_dir().join(format!("rss-test-{:032x}", rand::random::<u128>()));
        std::fs::create_dir_all(&directory).unwrap();
        let data_path = directory.join("subscriptions.json");
        let settings_path = directory.join("settings.json");
        let mut service = RssService {
            settings: json!({"enabled": false, "check_interval": 300}),
            subscriptions: json!({
                "1": {"rss_feeds": {
                    "https://a.example/feed": {"title":"A", "keywords":["rust"]},
                    "https://b.example/feed": {"title":"B", "keywords":[]}
                }},
                "2": {"rss_feeds": {"https://c.example/feed": {"title":"C", "keywords":[]}}}
            }),
            data_path: data_path.to_string_lossy().into_owned(),
            settings_path: settings_path.to_string_lossy().into_owned(),
        };

        assert!(
            service
                .remove_subscription("1", "https://a.example/feed", Some("rust"))
                .unwrap()
        );
        assert!(
            !service
                .remove_subscription("2", "https://missing.example/feed", None)
                .unwrap()
        );
        assert!(
            service
                .remove_subscription("1", "https://b.example/feed", None)
                .unwrap()
        );
        assert!(
            service
                .remove_subscription("1", "https://a.example/feed", None)
                .unwrap()
        );
        assert!(service.subscriptions.get("1").is_none());
        assert!(service.subscriptions.get("2").is_some());
        assert_eq!(
            std::fs::read_to_string(&data_path).unwrap(),
            serde_json::to_string_pretty(&service.subscriptions).unwrap()
        );

        service.set_enabled(true).unwrap();
        let saved_settings: Value =
            serde_json::from_slice(&std::fs::read(&settings_path).unwrap()).unwrap();
        assert_eq!(saved_settings["enabled"], true);
        assert_eq!(saved_settings["check_interval"], 300);
        std::fs::remove_dir_all(directory).unwrap();
    }
}
