use crate::database;
use anyhow::{Context, Result, ensure};
use axum::{
    Form, Router,
    extract::{DefaultBodyLimit, Path, State},
    http::{StatusCode, header},
    response::{Html, IntoResponse, Redirect, Response},
    routing::get,
};
use reqwest::Url;
use serde::Deserialize;
use sqlx::SqlitePool;
use std::{sync::Arc, time::Duration};
use tokio::net::TcpListener;

const SITEVERIFY_URL: &str = "https://challenges.cloudflare.com/turnstile/v0/siteverify";
const ACTION: &str = "telegram_verify";
const PAGE: &str = include_str!("turnstile/page.html");
const WIDGET: &str = include_str!("turnstile/widget.html");
const WIDGET_SCRIPTS: &str = r#"<script defer src="/verify/widget.js"></script>
<script defer src="https://challenges.cloudflare.com/turnstile/v0/api.js"></script>"#;
const CSP: &str = "default-src 'none'; style-src 'self'; script-src 'self' https://challenges.cloudflare.com; frame-src https://challenges.cloudflare.com; connect-src 'self' https://challenges.cloudflare.com; base-uri 'none'; frame-ancestors 'none'; form-action 'self'";

struct Web {
    db: SqlitePool,
    site_key: String,
    secret_key: String,
    hostname: String,
    bot_username: String,
    client: reqwest::Client,
    siteverify_url: String,
}

pub async fn start(db: SqlitePool, bot_username: &str) -> Result<Url> {
    let site_key = env_value("TURNSTILE_SITE_KEY")?;
    let secret_key = env_value("TURNSTILE_SECRET_KEY")?;
    ensure!(is_url_safe(&site_key), "TURNSTILE_SITE_KEY 格式无效");
    ensure!(is_url_safe(bot_username), "Telegram 机器人用户名格式无效");
    let public_url =
        Url::parse(&env_value("TURNSTILE_PUBLIC_URL")?).context("TURNSTILE_PUBLIC_URL 格式无效")?;
    ensure!(
        public_url.scheme() == "https"
            && public_url.domain().is_some()
            && public_url.username().is_empty()
            && public_url.password().is_none()
            && public_url.path() == "/"
            && public_url.query().is_none()
            && public_url.fragment().is_none(),
        "TURNSTILE_PUBLIC_URL 必须是 HTTPS 域名地址，例如 https://verify.example.com"
    );
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(8))
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    let app = router(Web {
        db,
        site_key,
        secret_key,
        hostname: public_url.host_str().expect("validated hostname").into(),
        bot_username: bot_username.into(),
        client,
        siteverify_url: SITEVERIFY_URL.into(),
    });
    let address = std::env::var("TURNSTILE_LISTEN_ADDR").unwrap_or("127.0.0.1:8080".into());
    let listener = TcpListener::bind(&address)
        .await
        .context("无法启动 Turnstile 验证网页，请检查 TURNSTILE_LISTEN_ADDR")?;
    tracing::info!(%address, "Turnstile verification server is listening");
    tokio::spawn(async move {
        if let Err(error) = axum::serve(listener, app).await {
            tracing::error!(%error, "Turnstile verification server stopped");
        }
    });
    Ok(public_url)
}

fn env_value(name: &str) -> Result<String> {
    std::env::var(name)
        .ok()
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
        .with_context(|| format!("缺少 {name}"))
}

fn is_url_safe(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
}

pub fn valid_code(code: &str) -> bool {
    code.len() == 32 && code.bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn router(state: Web) -> Router {
    Router::new()
        .route("/verify/{code}", get(verify_page).post(submit_token))
        .route(
            "/verify/style.css",
            get(|| async {
                (
                    [(header::CONTENT_TYPE, "text/css; charset=utf-8")],
                    include_str!("turnstile/style.css"),
                )
            }),
        )
        .route(
            "/verify/widget.js",
            get(|| async {
                (
                    [(header::CONTENT_TYPE, "text/javascript; charset=utf-8")],
                    include_str!("turnstile/widget.js"),
                )
            }),
        )
        .layer(DefaultBodyLimit::max(8192))
        .with_state(Arc::new(state))
}

fn page(status: StatusCode, title: &str, message: &str, content: &str, scripts: &str) -> Response {
    (
        status,
        [
            (header::CACHE_CONTROL, "no-store"),
            (header::CONTENT_SECURITY_POLICY, CSP),
            (header::REFERRER_POLICY, "no-referrer"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        ],
        Html(
            PAGE.replace("{{title}}", title)
                .replace("{{message}}", message)
                .replace("{{content}}", content)
                .replace("{{scripts}}", scripts),
        ),
    )
        .into_response()
}

fn button(href: &str, label: &str) -> String {
    format!(r#"<a class="button" href="{href}">{label}</a>"#)
}

impl Web {
    fn expired(&self) -> Response {
        page(
            StatusCode::GONE,
            "验证链接已失效",
            "请回到机器人私聊，重新发送一条消息获取验证链接。",
            &button(
                &format!("https://t.me/{}", self.bot_username),
                "返回 Telegram",
            ),
            "",
        )
    }

    fn completed(&self, code: &str, status: StatusCode) -> Response {
        let href = format!("https://t.me/{}?start=verify_{code}", self.bot_username);
        page(
            status,
            "网页验证通过",
            "请使用刚才发送消息的账号返回机器人私聊。如果 Telegram 显示「开始」按钮，请点一下。",
            &button(&href, "返回 Telegram 确认"),
            "",
        )
    }
}

fn retry(status: StatusCode, message: &str, code: &str) -> Response {
    page(
        status,
        "请重新验证",
        message,
        &button(&format!("/verify/{code}"), "重新验证"),
        "",
    )
}

async fn verify_page(State(web): State<Arc<Web>>, Path(code): Path<String>) -> Response {
    if !valid_code(&code) {
        return web.expired();
    }
    match database::browser_verification(&web.db, &code).await {
        Ok(Some(true)) => web.completed(&code, StatusCode::OK),
        Ok(Some(false)) => page(
            StatusCode::OK,
            "人机验证",
            "网页正在验证。若出现复选框，请按提示操作。",
            &WIDGET
                .replace("{{site_key}}", &web.site_key)
                .replace("{{action}}", ACTION)
                .replace("{{code}}", &code),
            WIDGET_SCRIPTS,
        ),
        Ok(None) => web.expired(),
        Err(error) => database_unavailable(&code, error),
    }
}

#[derive(Deserialize)]
struct Submission {
    response: String,
}

#[derive(Deserialize)]
struct SiteverifyResult {
    success: bool,
    hostname: Option<String>,
    action: Option<String>,
    cdata: Option<String>,
    #[serde(rename = "error-codes", default)]
    errors: Vec<String>,
}

impl SiteverifyResult {
    fn accepts(&self, hostname: &str, code: &str) -> bool {
        self.success
            && self.hostname.as_deref() == Some(hostname)
            && self.action.as_deref() == Some(ACTION)
            && self.cdata.as_deref() == Some(code)
    }
}

async fn submit_token(
    State(web): State<Arc<Web>>,
    Path(code): Path<String>,
    Form(form): Form<Submission>,
) -> Response {
    if !valid_code(&code) {
        return web.expired();
    }
    if form.response.is_empty() || form.response.len() > 2048 {
        return retry(StatusCode::BAD_REQUEST, "验证凭证无效，请重试。", &code);
    }
    match database::reserve_verification_submit(&web.db, &code).await {
        Ok(true) => {}
        Ok(false) => return inactive_submission(&web, &code).await,
        Err(error) => return database_unavailable(&code, error),
    }
    let verification = async {
        web.client
            .post(&web.siteverify_url)
            .json(&serde_json::json!({"secret": web.secret_key, "response": form.response}))
            .send()
            .await?
            .error_for_status()?
            .json::<SiteverifyResult>()
            .await
    }
    .await;
    let result = match verification {
        Ok(result) => result,
        Err(error) => {
            tracing::warn!(%error, "Turnstile Siteverify request failed");
            return provider_unavailable(&code);
        }
    };
    if !result.success
        && result.errors.iter().any(|error| {
            matches!(
                error.as_str(),
                "internal-error" | "missing-input-secret" | "invalid-input-secret"
            )
        })
    {
        tracing::warn!(errors = ?result.errors, "Turnstile Siteverify is unavailable");
        return provider_unavailable(&code);
    }
    if !result.accepts(&web.hostname, &code) {
        return retry(StatusCode::BAD_REQUEST, "验证未通过，请重试。", &code);
    }
    match database::mark_browser_verified(&web.db, &code).await {
        Ok(true) => verified_redirect(&code),
        Ok(false) => inactive_submission(&web, &code).await,
        Err(error) => database_unavailable(&code, error),
    }
}

async fn inactive_submission(web: &Web, code: &str) -> Response {
    match database::browser_verification(&web.db, code).await {
        Ok(Some(true)) => web.completed(code, StatusCode::CONFLICT),
        Ok(Some(false)) => retry(StatusCode::TOO_MANY_REQUESTS, "请稍等几秒再重试。", code),
        Ok(None) => web.expired(),
        Err(error) => database_unavailable(code, error),
    }
}

fn verified_redirect(code: &str) -> Response {
    (
        [(header::CACHE_CONTROL, "no-store")],
        Redirect::to(&format!("/verify/{code}")),
    )
        .into_response()
}

fn provider_unavailable(code: &str) -> Response {
    retry(
        StatusCode::SERVICE_UNAVAILABLE,
        "验证服务暂时不可用，请稍后重试。",
        code,
    )
}

fn database_unavailable(code: &str, error: anyhow::Error) -> Response {
    tracing::error!(%error, "Turnstile session operation failed");
    provider_unavailable(code)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::database::VerificationPurpose;
    use proptest::prelude::*;

    proptest! {
        #[test]
        fn only_session_bound_success_is_accepted(
            success in any::<bool>(),
            host in prop::option::of(prop_oneof![Just("verify.example.test".to_owned()), "[a-z.]{0,40}"]),
            action in prop::option::of(prop_oneof![Just(ACTION.to_owned()), "[a-z_]{0,25}"]),
            data in prop::option::of(prop_oneof![Just("0123456789abcdef0123456789abcdef".to_owned()), "[a-f0-9]{0,40}"]),
        ) {
            let code = "0123456789abcdef0123456789abcdef";
            let response = SiteverifyResult {
                success,
                hostname: host.clone(),
                action: action.clone(),
                cdata: data.clone(),
                errors: Vec::new(),
            };
            let expected = success
                && host.as_deref() == Some("verify.example.test")
                && action.as_deref() == Some(ACTION)
                && data.as_deref() == Some(code);
            prop_assert_eq!(response.accepts("verify.example.test", code), expected);
        }

        #[test]
        fn session_codes_are_exactly_32_ascii_hex_bytes(
            code in prop_oneof!["[a-fA-F0-9]{32}", ".{0,50}"],
        ) {
            let expected = code.len() == 32
                && code.chars().all(|character| "0123456789abcdefABCDEF".contains(character));
            prop_assert_eq!(valid_code(&code), expected);
        }
    }

    #[test]
    fn all_provider_binding_combinations() {
        for mask in 0..16 {
            let response = SiteverifyResult {
                success: mask & 1 != 0,
                hostname: Some(
                    if mask & 2 != 0 {
                        "verify.example.test"
                    } else {
                        "other.test"
                    }
                    .into(),
                ),
                action: Some(if mask & 4 != 0 { ACTION } else { "other" }.into()),
                cdata: Some(if mask & 8 != 0 { "session" } else { "other" }.into()),
                errors: Vec::new(),
            };
            assert_eq!(
                response.accepts("verify.example.test", "session"),
                mask == 15
            );
        }
    }

    #[tokio::test]
    async fn verifies_provider_response_before_accepting_telegram_confirmation() {
        let file =
            std::env::temp_dir().join(format!("turnstile-web-{:032x}.db", rand::random::<u128>()));
        let db = database::connect(file.to_str().unwrap()).await.unwrap();
        let provider = Router::new().route(
            "/siteverify",
            axum::routing::post(|body: axum::body::Bytes| async move {
                let request: serde_json::Value = serde_json::from_slice(&body).unwrap();
                assert_eq!(request["secret"], "fixture-secret");
                let (kind, code) = request["response"].as_str().unwrap().split_once(':').unwrap();
                let data = match kind {
                    "invalid" => serde_json::json!({"success":false,"error-codes":["invalid-input-response"]}),
                    "unavailable" => serde_json::json!({"success":false,"error-codes":["internal-error"]}),
                    _ => serde_json::json!({
                        "success": true,
                        "hostname": if kind == "hostname" { "other.example.test" } else { "verify.example.test" },
                        "action": if kind == "action" { "other_action" } else { ACTION },
                        "cdata": if kind == "session" { "other-session" } else { code },
                    }),
                };
                ([(header::CONTENT_TYPE, "application/json")], data.to_string())
            }),
        );
        let provider_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let provider_url = format!(
            "http://{}/siteverify",
            provider_listener.local_addr().unwrap()
        );
        let provider_task =
            tokio::spawn(async move { axum::serve(provider_listener, provider).await.unwrap() });

        let verification = router(Web {
            db: db.clone(),
            site_key: "fixture-site-key".into(),
            secret_key: "fixture-secret".into(),
            hostname: "verify.example.test".into(),
            bot_username: "ExampleBot".into(),
            client: reqwest::Client::new(),
            siteverify_url: provider_url,
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let web_task =
            tokio::spawn(async move { axum::serve(listener, verification).await.unwrap() });
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();

        for (user, kind, expected) in [
            (41, "invalid", StatusCode::BAD_REQUEST),
            (42, "hostname", StatusCode::BAD_REQUEST),
            (43, "action", StatusCode::BAD_REQUEST),
            (44, "session", StatusCode::BAD_REQUEST),
            (45, "unavailable", StatusCode::SERVICE_UNAVAILABLE),
            (46, "valid", StatusCode::SEE_OTHER),
        ] {
            database::upsert_user(&db, user, None, "Contact", None, None)
                .await
                .unwrap();
            let code = database::issue_verification(&db, user, VerificationPurpose::Admission, 300)
                .await
                .unwrap();
            let url = format!("{base}/verify/{code}");
            let page = client.get(&url).send().await.unwrap();
            assert_eq!(page.headers()[header::CACHE_CONTROL], "no-store");
            let html = page.text().await.unwrap();
            assert!(html.contains(&format!(r#"data-cdata="{code}""#)));
            assert!(!html.contains("fixture-secret"));
            assert!(!html.contains("?start=verify_"));

            let response = client
                .post(&url)
                .form(&[("response", format!("{kind}:{code}"))])
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), expected, "case {kind}");
            assert!(
                !database::get_user(&db, user)
                    .await
                    .unwrap()
                    .unwrap()
                    .is_verified
            );
            if kind == "valid" {
                let repeated = client
                    .post(&url)
                    .form(&[("response", format!("{kind}:{code}"))])
                    .send()
                    .await
                    .unwrap();
                assert_eq!(repeated.status(), StatusCode::CONFLICT);
                assert!(
                    repeated
                        .text()
                        .await
                        .unwrap()
                        .contains(&format!("https://t.me/ExampleBot?start=verify_{code}"))
                );
                let html = client.get(&url).send().await.unwrap().text().await.unwrap();
                assert!(html.contains(&format!("https://t.me/ExampleBot?start=verify_{code}")));
                assert_eq!(
                    database::finish_verification(&db, user, &code, true, true)
                        .await
                        .unwrap(),
                    Some(VerificationPurpose::Admission)
                );
                assert_eq!(
                    client.get(&url).send().await.unwrap().status(),
                    StatusCode::GONE
                );
                assert_eq!(
                    client
                        .post(&url)
                        .form(&[("response", format!("{kind}:{code}"))])
                        .send()
                        .await
                        .unwrap()
                        .status(),
                    StatusCode::GONE
                );
            } else {
                assert_eq!(
                    database::finish_verification(&db, user, &code, true, true)
                        .await
                        .unwrap(),
                    None
                );
                let again = client
                    .post(&url)
                    .form(&[("response", format!("valid:{code}"))])
                    .send()
                    .await
                    .unwrap();
                assert_eq!(again.status(), StatusCode::TOO_MANY_REQUESTS);
            }
        }
        web_task.abort();
        provider_task.abort();
        db.close().await;
        let _ = std::fs::remove_file(file);
    }
}
