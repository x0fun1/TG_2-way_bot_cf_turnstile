//! Runs the shipped bot against a local Telegram API fixture. Set RUST_SMOKE_IMAGE
//! to exercise the same checks in a Docker image with Linux host networking.

use anyhow::{Context, Result, ensure};
use axum::{
    Router,
    body::Bytes,
    extract::{Path, State},
    http::{StatusCode, Uri, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde_json::{Value, json};
use sqlx::{
    SqlitePool,
    sqlite::{SqliteConnectOptions, SqlitePoolOptions},
};
use std::{
    fs::{self, File},
    path::{Path as FsPath, PathBuf},
    process::{Child, Command, Stdio},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::net::TcpListener;

const FORUM: i64 = -1001234567890;
const ADMIN: i64 = 500;
const BOT: i64 = 9000;

#[derive(Clone)]
struct Call {
    method: String,
    input: Value,
    output: Value,
}

#[derive(Default)]
struct TelegramData {
    updates: Vec<Value>,
    calls: Vec<Call>,
    message_count: i64,
    topic_count: i64,
    retried_edit: bool,
}

#[derive(Clone, Default)]
struct Telegram(Arc<Mutex<TelegramData>>);

impl Telegram {
    fn push(&self, kind: &str, payload: Value) {
        let mut data = self.0.lock().unwrap();
        let id = data.updates.len() + 1;
        data.updates.push(json!({"update_id":id, (kind):payload}));
    }

    fn text(&self, user: i64, id: i64, text: &str) {
        self.push("message", message(user, user, id, text));
    }

    fn click(&self, user: i64, id: &str, prompt: &Value, data: &str) {
        self.push(
            "callback_query",
            json!({
                "id": id, "from": person(user), "message": prompt,
                "chat_instance": "fixture", "data": data,
            }),
        );
    }

    async fn wait(&self, method: &str, matches: impl Fn(&Value) -> bool) -> Result<Call> {
        let result = tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                let found = self
                    .0
                    .lock()
                    .unwrap()
                    .calls
                    .iter()
                    .find(|call| call.method == method && matches(&call.input))
                    .cloned();
                if let Some(found) = found {
                    return found;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await;
        result.with_context(|| {
            let log: Vec<_> = self
                .0
                .lock()
                .unwrap()
                .calls
                .iter()
                .rev()
                .take(12)
                .map(|call| format!("{} {}", call.method, call.input))
                .collect();
            format!("no matching Telegram {method} request. Recent requests: {log:?}")
        })
    }

    async fn wait_text(&self, chat: i64, text: &str) -> Result<Call> {
        self.wait("sendmessage", |request| {
            request["chat_id"] == chat && contains(request, "text", text)
        })
        .await
    }

    async fn link(&self, user: i64, message_id: i64) -> Result<(String, Value)> {
        self.text(user, message_id, "please relay this");
        let sent = self.wait_text(user, "返回 Telegram 确认").await?;
        let url = sent
            .input
            .pointer("/reply_markup/inline_keyboard/0/0/url")
            .and_then(Value::as_str)
            .context("single verification link missing")?;
        let code = url
            .strip_prefix("https://verify.example.test/verify/")
            .context("wrong verification origin")?;
        ensure!(
            rust_core::turnstile::valid_code(code),
            "invalid verification session code"
        );
        Ok((code.to_owned(), sent.output))
    }

    fn confirm(&self, user: i64, id: i64, code: &str) {
        self.text(user, id, &format!("/start verify_{code}"));
    }
}

fn person(id: i64) -> Value {
    if id == BOT {
        json!({"id": BOT, "is_bot": true, "first_name":"Fixture", "username":"FixtureBot",
            "can_join_groups":true, "can_read_all_group_messages":false, "supports_inline_queries":false,
            "has_main_web_app":false})
    } else {
        json!({"id":id, "is_bot":false,"first_name":format!("Fixture {id}")})
    }
}

fn message(sender: i64, chat: i64, id: i64, text: &str) -> Value {
    let chat = if chat == FORUM {
        json!({"id":chat,"type":"supergroup","title":"Fixture","is_forum":true})
    } else {
        json!({"id":chat,"type":"private","first_name":"Fixture"})
    };
    json!({"message_id": id,"date":chrono::Utc::now().timestamp(),"chat":chat,"from":person(sender),"text":text})
}

fn photo(sender: i64, chat: i64, id: i64, group: &str) -> Value {
    let mut photo = message(sender, chat, id, "");
    photo.as_object_mut().unwrap().remove("text");
    photo["media_group_id"] = json!(group);
    photo["photo"] = json!([{"file_id":format!("photo-{id}"),"file_unique_id":format!("unique-{id}"),"width":100,"height":100}]);
    photo
}

fn contains(value: &Value, field: &str, fragment: &str) -> bool {
    value[field]
        .as_str()
        .is_some_and(|text| text.contains(fragment))
}

fn reply_json(payload: Value) -> Response {
    (
        [(header::CONTENT_TYPE, "application/json")],
        payload.to_string(),
    )
        .into_response()
}

fn telegram_message(data: &mut TelegramData, input: &Value, edited: bool) -> Value {
    data.message_count += 1;
    let chat = input["chat_id"].as_i64().unwrap();
    let id = if edited {
        input["message_id"].as_i64().unwrap()
    } else {
        1000 + data.message_count
    };
    let mut sent = message(BOT, chat, id, input["text"].as_str().unwrap_or(""));
    for field in ["reply_markup", "message_thread_id", "entities"] {
        if let Some(value) = input.get(field) {
            sent[field] = value.clone();
        }
    }
    sent
}

async fn telegram_api(
    State(telegram): State<Telegram>,
    Path(method): Path<String>,
    body: Bytes,
) -> Response {
    let method = method.to_ascii_lowercase();
    let input = if body.is_empty() {
        json!({})
    } else {
        serde_json::from_slice(&body).unwrap()
    };
    if method == "getupdates" {
        let offset = input["offset"].as_u64().unwrap_or(1).saturating_sub(1) as usize;
        let lines = telegram
            .0
            .lock()
            .unwrap()
            .updates
            .iter()
            .skip(offset)
            .cloned()
            .collect::<Vec<_>>();
        if lines.is_empty() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        return reply_json(json!({"ok":true,"result":lines}));
    }
    let mut data = telegram.0.lock().unwrap();
    let output = match method.as_str() {
        "getme" => person(BOT),
        "getwebhookinfo" => {
            json!({"url":"","has_custom_certificate":false,"pending_update_count":0})
        }
        "createforumtopic" => {
            data.topic_count += 1;
            json!({"message_thread_id":99+data.topic_count,"name":input["name"],"icon_color":7322096})
        }
        "getuserprofilephotos" => json!({"total_count":0,"photos":[]}),
        "sendmessage" | "editmessagetext" => {
            telegram_message(&mut data, &input, method == "editmessagetext")
        }
        "copymessage" => {
            data.message_count += 1;
            json!({"message_id":1000 + data.message_count})
        }
        "copymessages" => Value::Array(
            input["message_ids"]
                .as_array()
                .unwrap()
                .iter()
                .map(|_| {
                    data.message_count += 1;
                    json!({"message_id":1000+data.message_count})
                })
                .collect(),
        ),
        "setmycommands" | "answercallbackquery" | "deletewebhook" | "deletemessage" => json!(true),
        _ => {
            return (
                StatusCode::NOT_IMPLEMENTED,
                format!("unexpected Telegram method {method}"),
            )
                .into_response();
        }
    };
    let retry = method == "editmessagetext" && input["text"] == "user edited" && !data.retried_edit;
    data.retried_edit |= retry;
    data.calls.push(Call {
        method,
        input,
        output: output.clone(),
    });
    if retry {
        return reply_json(
            json!({"ok":false,"error_code":429,"description":"Too Many Requests","parameters":{"retry_after":0}}),
        );
    }
    reply_json(json!({"ok":true, "result":output}))
}

struct BotProcess {
    child: Child,
    log: PathBuf,
    container: Option<String>,
}

impl BotProcess {
    fn launch(workdir: &FsPath, api: &str, web_port: u16, image: Option<&str>) -> Result<Self> {
        let data = workdir.join("data");
        let fixture_db = data.join("bot.db");
        let database = if image.is_some() {
            "/app/data/bot.db".to_owned()
        } else {
            fixture_db.to_string_lossy().into_owned()
        };
        let env_vars = [
            ("BOT_TOKEN", "9000:smoke-fixture".into()),
            ("TELOXIDE_API_URL", api.into()),
            ("DATABASE_PATH", database),
            ("FORUM_GROUP_ID", FORUM.to_string()),
            ("ADMIN_IDS", ADMIN.to_string()),
            ("VERIFICATION_ENABLED", "true".into()),
            ("AUTO_UNBLOCK_ENABLED", "true".into()),
            ("TURNSTILE_PUBLIC_URL", "https://verify.example.test".into()),
            ("TURNSTILE_SITE_KEY", "test-site".into()),
            ("TURNSTILE_SECRET_KEY", "test-secret".into()),
            ("TURNSTILE_LISTEN_ADDR", format!("127.0.0.1:{web_port}")),
            ("MAX_MESSAGES_PER_MINUTE", "6".into()),
            ("RSS_ENABLED", "false".into()),
            ("GEMINI_BASE_URL", api.into()),
            ("GEMINI_API_KEY", "fixture-gemini".into()),
            ("OPENAI_BASE_URL", format!("{api}/v1")),
            ("OPENAI_API_KEY", "fixture-openai".into()),
            ("RUST_LOG", "info".into()),
        ];
        let log = workdir.join("bot.log");
        let logfile = File::create(&log)?;
        let (mut command, name) = if let Some(image) = image {
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                fs::set_permissions(&data, fs::Permissions::from_mode(0o777))?;
            }
            let name = format!("telegram-smoke-{:016x}", rand::random::<u64>());
            let mut command = Command::new("docker");
            command
                .args([
                    "run",
                    "--rm",
                    "--name",
                    &name,
                    "--network",
                    "host",
                    "--volume",
                ])
                .arg(format!("{}:/app/data", data.display()));
            for (key, value) in env_vars {
                command.arg("--env").arg(format!("{key}={value}"));
            }
            command.arg(image);
            (command, Some(name))
        } else {
            let mut command = Command::new(env!("CARGO_BIN_EXE_rust-core"));
            command.envs(env_vars);
            (command, None)
        };
        let child = command
            .current_dir(workdir)
            .stdout(logfile.try_clone()?)
            .stderr(logfile)
            .spawn()
            .context("starting Rust bot for smoke test")?;
        Ok(Self {
            child,
            log,
            container: name,
        })
    }

    fn report_container(&self, image: Option<&str>) -> Result<()> {
        if let (Some(container), Some(image)) = (&self.container, image) {
            for args in [
                [
                    "stats",
                    "--no-stream",
                    "--format",
                    "container: {{.CPUPerc}} CPU, {{.MemUsage}}",
                    container,
                ],
                [
                    "image",
                    "inspect",
                    "--format",
                    "image size: {{.Size}} bytes",
                    image,
                ],
            ] {
                let result = Command::new("docker").args(args).output()?;
                ensure!(
                    result.status.success(),
                    "Docker resource check failed: {}",
                    String::from_utf8_lossy(&result.stderr)
                );
                print!("{}", String::from_utf8_lossy(&result.stdout));
            }
        }
        Ok(())
    }
}

impl Drop for BotProcess {
    fn drop(&mut self) {
        if let Some(name) = &self.container {
            let _ = Command::new("docker")
                .args(["rm", "--force", name])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status();
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

async fn seed(db_path: &FsPath, api: &str) -> Result<()> {
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(
            SqliteConnectOptions::new()
                .filename(db_path)
                .create_if_missing(true),
        )
        .await?;
    sqlx::raw_sql(include_str!("fixtures/legacy_schema.sql"))
        .execute(&pool)
        .await?;
    sqlx::raw_sql(include_str!("../src/turnstile/schema.sql"))
        .execute(&pool)
        .await?;
    for (user, purpose) in [(101, "admission"), (104, "admission"), (106, "unblock")] {
        sqlx::query("INSERT INTO users (user_id,first_name) VALUES (?,'Fixture')")
            .bind(user)
            .execute(&pool)
            .await?;
        sqlx::query("INSERT INTO turnstile_sessions (user_id,code,purpose,expires_at,passed) VALUES (?,?,?,unixepoch()+600,1)")
            .bind(user).bind(format!("{:032x}", rand::random::<u128>())).bind(purpose).execute(&pool).await?;
    }
    sqlx::raw_sql("INSERT INTO users (user_id,first_name,is_verified) VALUES (105,'Legacy',1);
        INSERT INTO blacklist (user_id,reason,blocked_by) VALUES (106,'Temporary',500);
        INSERT INTO filtered_messages (user_id,message_id,content,reason) VALUES (105,10,'legacy moderation item','archive');")
        .execute(&pool).await?;
    pool.close().await;
    let data = db_path.parent().unwrap();
    let url = format!("{api}/feed.xml");
    fs::write(data.join("rss_settings.json"), json!({"enabled":true,"authorized_users":[105],"data_file":"./data/rss_subscriptions.json"}).to_string())?;
    fs::write(
        data.join("rss_subscriptions.json"),
        json!({"105":{"rss_feeds":{(url):{"title":"Legacy RSS","last_entry_id":"one"}}}})
            .to_string(),
    )?;
    Ok(())
}

async fn exercise(telegram: &Telegram, db: &SqlitePool, origin: &str) -> Result<()> {
    telegram.text(101, 10, "/start");
    telegram.wait_text(101, "打开人机验证链接").await?;
    let (first, _) = telegram.link(101, 11).await?;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()?;
    let page = client
        .get(format!("{origin}/verify/{first}"))
        .send()
        .await?
        .error_for_status()?
        .text()
        .await?;
    ensure!(
        page.contains(&format!("https://t.me/FixtureBot?start=verify_{first}")),
        "confirmation link missing"
    );
    telegram.confirm(101, 12, &first);
    telegram.wait_text(101, "验证成功").await?;
    let copied = telegram
        .wait("copymessage", |call| {
            call["from_chat_id"] == 101 && call["message_id"] == 11
        })
        .await?;
    let copied_id = copied.output["message_id"].as_i64().unwrap();
    telegram.push("edited_message", message(101, 101, 11, "user edited"));
    telegram
        .wait("editmessagetext", |call| {
            call["chat_id"] == FORUM
                && call["message_id"] == copied_id
                && call["text"] == "user edited"
        })
        .await?;

    let mut admin_reply = message(ADMIN, FORUM, 21, "admin response");
    admin_reply["message_thread_id"] = copied.input["message_thread_id"].clone();
    admin_reply["is_topic_message"] = json!(true);
    admin_reply["reply_to_message"] = message(BOT, FORUM, copied_id, "user edited");
    telegram.push("message", admin_reply.clone());
    let admin_copy = telegram
        .wait("copymessage", |call| {
            call["chat_id"] == 101 && call["message_id"] == 21
        })
        .await?;
    assert_eq!(admin_copy.input["reply_parameters"]["message_id"], 11);
    admin_reply["text"] = json!("admin edited");
    telegram.push("edited_message", admin_reply);
    telegram
        .wait("editmessagetext", |call| {
            call["chat_id"] == 101 && call["text"] == "admin edited"
        })
        .await?;
    let thread = copied.input["message_thread_id"].clone();
    for id in [61, 62] {
        let mut item = photo(ADMIN, FORUM, id, "admin-album");
        item["message_thread_id"] = thread.clone();
        item["is_topic_message"] = json!(true);
        telegram.push("message", item);
    }
    let mut after_album = message(ADMIN, FORUM, 63, "admin message behind the album");
    after_album["message_thread_id"] = thread;
    after_album["is_topic_message"] = json!(true);
    telegram.push("message", after_album);
    telegram
        .wait("copymessage", |call| {
            call["chat_id"] == 101 && call["message_id"] == 63
        })
        .await?;
    let admin_order: Vec<_> = telegram
        .0
        .lock()
        .unwrap()
        .calls
        .iter()
        .filter(|call| call.input["from_chat_id"] == FORUM && call.input["chat_id"] == 101)
        .map(|call| {
            (
                call.input["message_id"].clone(),
                call.input["message_ids"].clone(),
            )
        })
        .collect();
    assert_eq!(
        admin_order,
        [
            (json!(21), Value::Null),
            (Value::Null, json!([61, 62])),
            (json!(63), Value::Null)
        ]
    );

    let (album, _) = telegram.link(104, 41).await?;
    for id in [42, 43] {
        telegram.push("message", photo(104, 104, id, "pending-album"));
    }
    telegram.text(104, 44, "plain message behind the album");
    telegram.confirm(104, 45, &album);
    telegram.wait_text(104, "验证成功").await?;
    let order: Vec<_> = telegram
        .0
        .lock()
        .unwrap()
        .calls
        .iter()
        .filter(|call| {
            matches!(call.method.as_str(), "copymessage" | "copymessages")
                && call.input["from_chat_id"] == 104
        })
        .map(|call| {
            (
                call.input["message_id"].clone(),
                call.input["message_ids"].clone(),
            )
        })
        .collect();
    assert_eq!(
        order,
        [
            (json!(41), Value::Null),
            (Value::Null, json!([42, 43])),
            (json!(44), Value::Null)
        ]
    );
    telegram.text(105, 71, "/start");
    telegram.wait_text(105, "已通过人机验证").await?;
    telegram.text(105, 72, "legacy chat");
    telegram
        .wait("copymessage", |call| {
            call["from_chat_id"] == 105 && call["message_id"] == 72
        })
        .await?;
    telegram.text(105, 73, "/rss_list");
    telegram.wait_text(105, "Legacy RSS").await?;

    let (unblock, _) = telegram.link(106, 80).await?;
    let (pending, prompt) = telegram.link(102, 31).await?;
    let page = client
        .get(format!("{origin}/verify/{pending}"))
        .send()
        .await?
        .error_for_status()?
        .text()
        .await?;
    assert!(page.contains(&format!("data-cdata=\"{pending}\"")));
    assert!(!page.contains("?start=verify_"));
    let blank = client
        .post(format!("{origin}/verify/{pending}"))
        .form(&[("response", "")])
        .send()
        .await?;
    assert_eq!(blank.status(), reqwest::StatusCode::BAD_REQUEST);
    telegram.confirm(102, 32, &unblock);
    telegram.wait_text(102, "请使用当前 Telegram 账号").await?;
    telegram.click(102, "old-button", &prompt, "verify:old:0");
    telegram
        .wait("answercallbackquery", |call| {
            call["callback_query_id"] == "old-button" && contains(call, "text", "已失效")
        })
        .await?;
    telegram.confirm(106, 81, &unblock);
    telegram.wait_text(106, "自助解封成功").await?;

    for id in 90..98 {
        telegram.text(107, id, "rate limit");
    }
    telegram.wait_text(107, "继续超限将被永久封禁").await?;
    telegram.wait_text(107, "已被永久封禁").await?;
    assert!(
        sqlx::query_scalar::<_, bool>("SELECT permanent FROM blacklist WHERE user_id=107")
            .fetch_one(db)
            .await?
    );
    telegram.text(ADMIN, 98, "/unblock 107");
    telegram.wait_text(ADMIN, "用户 107 已解封").await?;
    let blocked: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM blacklist")
        .fetch_one(db)
        .await?;
    assert_eq!(blocked, 0);
    assert!(
        !sqlx::query_scalar::<_, bool>("SELECT is_verified FROM users WHERE user_id=102")
            .fetch_one(db)
            .await?
    );

    telegram.text(ADMIN, 100, "/view_filtered");
    telegram.wait_text(ADMIN, "legacy moderation item").await?;
    telegram.text(ADMIN, 101, "/panel");
    let panel = telegram.wait_text(ADMIN, "管理面板").await?;
    telegram.click(ADMIN, "open-ai", &panel.output, "panel:ai");
    let ai = telegram
        .wait("editmessagetext", |call| {
            call["chat_id"] == ADMIN && contains(call, "text", "AI 模型设置")
        })
        .await?;
    telegram.click(ADMIN, "list-gemini", &ai.output, "panel:ai:load:gemini");
    let models = telegram
        .wait("editmessagetext", |call| {
            call["chat_id"] == ADMIN && contains(call, "text", "gemini 模型列表")
        })
        .await?;
    let second = models
        .output
        .pointer("/reply_markup/inline_keyboard/1/0")
        .context("second-page Gemini model missing")?;
    assert_eq!(second["text"], "gemini-fixture-2");
    telegram.click(
        ADMIN,
        "choose-model",
        &models.output,
        second["callback_data"].as_str().unwrap(),
    );
    telegram
        .wait("editmessagetext", |call| {
            contains(call, "text", "Gemini：gemini-fixture-2")
        })
        .await?;
    assert_eq!(
        rust_core::database::model_name(db, "gemini").await?,
        "gemini-fixture-2"
    );
    telegram.click(ADMIN, "list-openai", &ai.output, "panel:ai:load:openai");
    telegram
        .wait("editmessagetext", |call| {
            contains(call, "text", "openai 模型列表")
        })
        .await?;

    telegram.text(
        ADMIN,
        102,
        "/addserver \"Local fixture\" localhost 22 username placeholder",
    );
    telegram.wait_text(ADMIN, "测试服务器已添加").await?;
    telegram.text(ADMIN, 103, "/rmserver");
    let remove = telegram.wait_text(ADMIN, "请选择要删除的服务器").await?;
    telegram.click(ADMIN, "remove-server", &remove.output, "nt:server:0");
    telegram.wait_text(ADMIN, "测试服务器已删除").await?;

    let calls = &telegram.0.lock().unwrap().calls;
    assert!(
        calls
            .iter()
            .filter(|call| call.method == "editmessagetext" && call.input["text"] == "user edited")
            .count()
            >= 2
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shipped_bot_preserves_verification_relay_and_administration() -> Result<()> {
    let fixture = tempfile::tempdir()?;
    fs::create_dir(fixture.path().join("data"))?;
    let db_path = fixture.path().join("data/bot.db");
    let telegram = Telegram::default();
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let api = format!("http://{}", listener.local_addr()?);
    let site = Router::new()
        .route("/bot9000:smoke-fixture/{method}", post(telegram_api))
        .route("/v1/models", get(|| async { reply_json(json!({"data":[{"id":"openai-fixture"}]})) }))
        .route("/v1beta/models", get(|uri: Uri| async move {
            if uri.query().is_some_and(|query| query.contains("pageToken=two")) {
                reply_json(json!({"models":[{"name":"projects/mock/models/gemini-fixture-2"}]}))
            } else {
                reply_json(json!({"models":[{"name":"models/gemini-fixture-1"}],"nextPageToken":"two"}))
            }
        }))
        .route("/feed.xml", get(|| async { "<rss><channel><title>Legacy RSS</title><item><guid>one</guid><title>Existing item</title></item></channel></rss>" }))
        .with_state(telegram.clone());
    let server = tokio::spawn(async move { axum::serve(listener, site).await });
    seed(&db_path, &api).await?;
    let port = std::net::TcpListener::bind("127.0.0.1:0")?
        .local_addr()?
        .port();
    let image = std::env::var("RUST_SMOKE_IMAGE").ok();
    let bot = BotProcess::launch(fixture.path(), &api, port, image.as_deref())?;
    let db = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(
            SqliteConnectOptions::new()
                .filename(&db_path)
                .read_only(true)
                .busy_timeout(Duration::from_secs(5)),
        )
        .await?;
    let result = exercise(&telegram, &db, &format!("http://127.0.0.1:{port}")).await;
    db.close().await;
    if result.is_ok() {
        bot.report_container(image.as_deref())?;
    }
    server.abort();
    result.with_context(|| fs::read_to_string(&bot.log).unwrap_or_default())
}
