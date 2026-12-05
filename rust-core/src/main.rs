use anyhow::{Context, Result};
use rust_core::{
    bot::{self, State},
    config::Config,
    database, turnstile,
};
use teloxide::{
    dispatching::UpdateFilterExt,
    prelude::*,
    types::{BotCommand, BotCommandScope},
};

async fn register_commands(bot: &Bot, admin_enabled: bool) -> Result<()> {
    let mut private = vec![
        BotCommand::new("start", "启动机器人"),
        BotCommand::new("help", "查看帮助说明"),
        BotCommand::new("getid", "查看当前 ID"),
    ];
    let mut group = vec![BotCommand::new("getid", "查看当前群组 ID")];
    if admin_enabled {
        for (command, description) in [
            ("block", "拉黑用户"),
            ("unblock", "解除拉黑"),
            ("panel", "打开管理面板"),
            ("blacklist", "查看黑名单"),
            ("stats", "查看统计信息"),
        ] {
            let command = BotCommand::new(command, description);
            private.push(command.clone());
            group.push(command);
        }
    }
    bot.set_my_commands(private)
        .scope(BotCommandScope::AllPrivateChats)
        .await?;
    bot.set_my_commands(group)
        .scope(BotCommandScope::AllGroupChats)
        .await?;
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let config = Config::from_env()?;
    let db = database::connect(&config.database_path).await?;
    let mut bot = Bot::new(config.bot_token.clone());
    if let Ok(base_url) = std::env::var("TELOXIDE_API_URL") {
        let url = reqwest::Url::parse(base_url.trim_end_matches('/'))
            .context("invalid TELOXIDE_API_URL")?;
        anyhow::ensure!(
            matches!(url.scheme(), "http" | "https") && url.host().is_some(),
            "TELOXIDE_API_URL must be an HTTP(S) endpoint"
        );
        bot = bot.set_api_url(url);
    }
    let me = bot.get_me().await?;
    let verification_url = if config.verification_enabled || config.auto_unblock_enabled {
        match turnstile::start(db.clone(), me.username()).await {
            Ok(url) => Some(url),
            Err(error) => {
                tracing::warn!(%error, "Turnstile verification is unavailable");
                None
            }
        }
    } else {
        None
    };
    let state = State::new(db, config.clone(), me.id.0 as i64, verification_url);
    register_commands(
        &bot,
        config.forum_group_id != 0 && !config.admin_ids.is_empty(),
    )
    .await?;
    let handler = dptree::entry()
        .branch(Update::filter_message().endpoint(bot::message_handler))
        .branch(Update::filter_edited_message().endpoint(bot::edited_message_handler))
        .branch(Update::filter_callback_query().endpoint(bot::callback_handler));
    tracing::info!(
        "Rust Telegram bot starting; database initialized with legacy-compatible schema"
    );
    Dispatcher::builder(bot, handler)
        .worker_queue_size(config.max_workers.saturating_mul(16).max(64))
        .distribution_function(|update| update.from().map(|user| user.id))
        .dependencies(dptree::deps![state])
        .enable_ctrlc_handler()
        .build()
        .dispatch()
        .await;
    Ok(())
}
