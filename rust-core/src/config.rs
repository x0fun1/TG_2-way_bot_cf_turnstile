use anyhow::{Context, Result};

#[derive(Debug, Clone)]
pub struct Config {
    pub bot_token: String,
    pub forum_group_id: i64,
    pub admin_ids: Vec<i64>,
    pub database_path: String,
    pub verification_enabled: bool,
    pub verification_timeout: i64,
    pub max_messages_per_minute: usize,
    pub max_workers: usize,
    pub queue_timeout_seconds: u64,
    pub auto_unblock_enabled: bool,
    pub gemini_api_key: Option<String>,
    pub gemini_base_url: Option<String>,
    pub openai_api_key: Option<String>,
    pub openai_base_url: String,
    pub rss_enabled: bool,
    pub rss_data_file: String,
    pub rss_check_interval: u64,
    pub rss_authorized_user_ids: Vec<i64>,
}

impl Config {
    pub fn from_env() -> Result<Self> {
        dotenvy::dotenv().ok();
        let bot_token = std::env::var("BOT_TOKEN").context("缺少 BOT_TOKEN")?;
        let parse_i64 = |key: &str, default: i64| -> Result<i64> {
            Ok(std::env::var(key)
                .unwrap_or_else(|_| default.to_string())
                .parse()?)
        };
        let admin_ids = std::env::var("ADMIN_IDS")
            .unwrap_or_default()
            .split(',')
            .filter(|s| !s.trim().is_empty())
            .map(|s| s.trim().parse())
            .collect::<Result<Vec<i64>, _>>()?;
        let rss_authorized_user_ids = std::env::var("RSS_AUTHORIZED_USER_IDS")
            .unwrap_or_default()
            .split(',')
            .filter(|s| !s.trim().is_empty())
            .map(|s| s.trim().parse())
            .collect::<Result<Vec<i64>, _>>()?;
        Ok(Self {
            bot_token,
            forum_group_id: parse_i64("FORUM_GROUP_ID", 0)?,
            admin_ids,
            database_path: std::env::var("DATABASE_PATH")
                .unwrap_or_else(|_| "./data/bot.db".into()),
            verification_enabled: std::env::var("VERIFICATION_ENABLED")
                .unwrap_or_else(|_| "true".into())
                .eq_ignore_ascii_case("true"),
            verification_timeout: parse_i64("VERIFICATION_TIMEOUT", 300)?.clamp(60, 3600),
            max_messages_per_minute: parse_i64("MAX_MESSAGES_PER_MINUTE", 30)?.max(1) as usize,
            max_workers: parse_i64("MAX_WORKERS", 5)?.clamp(1, 128) as usize,
            queue_timeout_seconds: parse_i64("QUEUE_TIMEOUT", 30)?.clamp(1, 300) as u64,
            auto_unblock_enabled: std::env::var("AUTO_UNBLOCK_ENABLED")
                .unwrap_or_else(|_| "true".into())
                .eq_ignore_ascii_case("true"),
            gemini_api_key: std::env::var("GEMINI_API_KEY")
                .ok()
                .filter(|s| !s.is_empty()),
            gemini_base_url: std::env::var("GEMINI_BASE_URL")
                .ok()
                .filter(|s| !s.trim().is_empty()),
            openai_api_key: std::env::var("OPENAI_API_KEY")
                .ok()
                .filter(|s| !s.is_empty()),
            openai_base_url: std::env::var("OPENAI_BASE_URL")
                .unwrap_or_else(|_| "https://api.openai.com/v1".into()),
            rss_enabled: std::env::var("RSS_ENABLED")
                .unwrap_or_else(|_| "false".into())
                .eq_ignore_ascii_case("true"),
            rss_data_file: std::env::var("RSS_DATA_FILE")
                .unwrap_or_else(|_| "./data/rss_subscriptions.json".into()),
            rss_check_interval: parse_i64("RSS_CHECK_INTERVAL", 300)?.max(30) as u64,
            rss_authorized_user_ids,
        })
    }
}
