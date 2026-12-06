use crate::{
    config::Config,
    database::{self, Mapping, VerificationPurpose},
    expiring_map::ExpiringMap,
    rate_limiter::{RateLimitDecision, RateLimiter},
    turnstile,
};
use anyhow::{Context, Result};
use reqwest::Url;
use sqlx::SqlitePool;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use teloxide::{
    ApiError, RequestError,
    prelude::*,
    types::{
        CallbackQuery, InlineKeyboardButton, InlineKeyboardButtonKind, InlineKeyboardMarkup,
        InputFile, InputMedia, InputMediaAnimation, InputMediaAudio, InputMediaDocument,
        InputMediaPhoto, InputMediaVideo, MediaKind, Message, MessageId, MessageKind,
        ReplyParameters, ThreadId, UserId,
    },
};
use tokio::sync::watch;

#[derive(Clone)]
pub struct State {
    pub db: SqlitePool,
    pub config: Arc<Config>,
    pub bot_id: i64,
    pub limiter: Arc<Mutex<RateLimiter>>,
    pending: Arc<Mutex<ExpiringMap<PendingMessages>>>,
    verification_url: Option<Url>,
    verification_sent: Arc<Mutex<ExpiringMap<()>>>,
    albums: Arc<Mutex<AlbumBuffers>>,
    workers: Arc<tokio::sync::Semaphore>,
    queue_timeout: std::time::Duration,
}
struct PendingMessages {
    created_at: Instant,
    messages: Vec<Message>,
    overflow_notified: bool,
}

impl PendingMessages {
    fn extend(&mut self, messages: impl IntoIterator<Item = Message>) -> bool {
        self.messages.extend(messages);
        self.messages.sort_by_key(|message| message.id.0);
        self.messages.dedup_by_key(|message| message.id.0);
        let overflowed = self.messages.len() > 5;
        self.messages.truncate(5);
        let notify = overflowed && !self.overflow_notified;
        self.overflow_notified |= overflowed;
        notify
    }
}
#[derive(Default)]
struct AlbumBuffers {
    groups: HashMap<(i64, String), AlbumBatch>,
    tails: HashMap<(i64, &'static str), watch::Receiver<()>>,
}
struct AlbumBatch {
    items: Vec<Message>,
    updated: Instant,
}
#[derive(Clone, Copy)]
struct AlbumRoute {
    user_id: i64,
    thread: i64,
    side: &'static str,
}

enum TopicRoute {
    Active(i64),
    VerificationRequired,
}

impl State {
    pub fn new(db: SqlitePool, config: Config, bot_id: i64, verification_url: Option<Url>) -> Self {
        let limiter = RateLimiter::new(
            config.max_messages_per_minute,
            std::time::Duration::from_secs(60),
        );
        let workers = Arc::new(tokio::sync::Semaphore::new(config.max_workers));
        let queue_timeout = std::time::Duration::from_secs(config.queue_timeout_seconds);
        let pending = ExpiringMap::new(Duration::from_secs(
            config.verification_timeout.max(1) as u64
        ));
        let config = Arc::new(config);
        Self {
            db,
            config,
            bot_id,
            limiter: Arc::new(Mutex::new(limiter)),
            pending: Arc::new(Mutex::new(pending)),
            verification_url,
            verification_sent: Arc::new(Mutex::new(ExpiringMap::new(Duration::from_secs(10)))),
            albums: Arc::new(Mutex::new(AlbumBuffers::default())),
            workers,
            queue_timeout,
        }
    }
}

fn add_quote(parameters: &mut ReplyParameters, quote: Option<&teloxide::types::TextQuote>) {
    let Some(quote) = quote else { return };
    parameters.quote = Some(quote.text.clone());
    parameters.quote_entities = Some(quote.entities.clone());
    parameters.quote_position = Some(quote.position);
}

fn external_reply_parameters(
    chat: ChatId,
    message: MessageId,
    quote: Option<&teloxide::types::TextQuote>,
) -> ReplyParameters {
    let mut parameters = ReplyParameters::new(message).chat_id(chat.into());
    add_quote(&mut parameters, quote);
    parameters
}

fn reply_fallback_candidates(reply: Option<ReplyParameters>) -> Vec<Option<ReplyParameters>> {
    let Some(reply) = reply else {
        return vec![None];
    };
    let mut without_quote = reply.clone();
    without_quote.quote = None;
    without_quote.quote_entities = None;
    without_quote.quote_position = None;
    let mut candidates = vec![Some(reply.clone())];
    if reply.quote.is_some() {
        candidates.push(Some(without_quote));
    }
    candidates.push(None);
    candidates
}

fn is_closed_forum_topic_error(text: &str) -> bool {
    let text = text.to_ascii_lowercase();
    [
        "thread is closed",
        "thread has been closed",
        "topic closed",
        "topic is closed",
        "topic was closed",
        "topic_closed",
    ]
    .iter()
    .any(|marker| text.contains(marker))
}

fn is_missing_forum_topic_error(text: &str) -> bool {
    let text = text.to_ascii_lowercase();
    [
        "thread not found",
        "topic not found",
        "thread_not_found",
        "topic_not_found",
    ]
    .iter()
    .any(|marker| text.contains(marker))
}

fn request_error_text(error: &anyhow::Error) -> String {
    error
        .downcast_ref::<RequestError>()
        .map(ToString::to_string)
        .unwrap_or_else(|| error.to_string())
}

async fn reopen_forum_topic(bot: &Bot, forum: ChatId, thread: i64) -> Result<()> {
    if let Err(error) = bot
        .reopen_forum_topic(forum, ThreadId(MessageId(thread as i32)))
        .await
        && !error
            .to_string()
            .to_ascii_lowercase()
            .contains("not modified")
    {
        return Err(error.into());
    }
    Ok(())
}

async fn recover_user_topic(
    bot: &Bot,
    state: &State,
    user_id: i64,
    thread: i64,
    error: &str,
) -> Result<Option<TopicRoute>> {
    let missing = is_missing_forum_topic_error(error);
    let closed = is_closed_forum_topic_error(error);
    if !missing && !closed {
        return Ok(None);
    }
    if missing && database::reset_deleted_topic(&state.db, user_id, thread).await? {
        state
            .verification_sent
            .lock()
            .expect("verification lock")
            .remove(user_id, Instant::now());
        tracing::info!(
            user_id,
            thread,
            "reset verification for a missing forum topic"
        );
    }
    let Some(user) = database::get_user(&state.db, user_id).await? else {
        return Ok(None);
    };
    if state.config.verification_enabled && !user.is_verified {
        return Ok(Some(TopicRoute::VerificationRequired));
    }
    if let Some(current) = user.thread_id {
        if closed && current == thread {
            reopen_forum_topic(bot, ChatId(state.config.forum_group_id), thread).await?;
        }
        return Ok(Some(TopicRoute::Active(current)));
    }
    if !user.is_verified {
        database::set_verified(&state.db, user_id, true).await?;
    }
    let replacement = get_or_create_thread(bot, state, &user).await?;
    Ok(Some(TopicRoute::Active(replacement)))
}

async fn build_reply_parameters(
    msg: &Message,
    state: &State,
    user_id: i64,
    source_side: &str,
) -> Result<Option<ReplyParameters>> {
    if let Some(source) = msg.reply_to_message() {
        let mapping = if source_side == "user" {
            database::mapping_for_user_message(&state.db, source.chat.id.0, source.id.0).await?
        } else {
            database::mapping_for_admin_message(&state.db, source.chat.id.0, source.id.0).await?
        };
        let Some(mapping) = mapping.filter(|mapping| mapping.user_id == user_id) else {
            return Ok(None);
        };
        let target = if source_side == "user" {
            mapping.admin_message_id
        } else {
            mapping.user_message_id
        };
        let mut parameters = ReplyParameters::new(MessageId(target)).allow_sending_without_reply();
        add_quote(&mut parameters, msg.quote());
        return Ok(Some(parameters));
    }

    let external = match &msg.kind {
        teloxide::types::MessageKind::Common(common) => common.external_reply.as_ref(),
        _ => None,
    };
    let Some(external) = external else {
        return Ok(None);
    };
    let (Some(chat), Some(message_id)) = (external.chat.as_ref(), external.message_id) else {
        return Ok(None);
    };
    Ok(Some(external_reply_parameters(
        ChatId(chat.id.0),
        message_id,
        msg.quote(),
    )))
}

async fn copy_message_with_reply_fallback(
    bot: &Bot,
    source_chat: ChatId,
    source_message: MessageId,
    destination_chat: ChatId,
    destination_thread: Option<ThreadId>,
    reply: Option<ReplyParameters>,
) -> Result<MessageId> {
    let attempts = reply_fallback_candidates(reply);

    for (index, parameters) in attempts.iter().cloned().enumerate() {
        let mut request = bot.copy_message(destination_chat, source_chat, source_message);
        if let Some(thread) = destination_thread {
            request = request.message_thread_id(thread);
        }
        if let Some(parameters) = parameters {
            request = request.reply_parameters(parameters);
        }
        match request.await {
            Ok(message_id) => return Ok(message_id),
            Err(error)
                if matches!(error, teloxide::RequestError::Api(_))
                    && index + 1 < attempts.len() =>
            {
                tracing::warn!(%error, "Copy with reply/quote failed; retrying with reduced reply context");
            }
            Err(error) => return Err(error.into()),
        }
    }
    anyhow::bail!("Telegram copy returned no message ID")
}

async fn send_media_group_with_reply_fallback(
    bot: &Bot,
    destination_chat: ChatId,
    destination_thread: Option<ThreadId>,
    media: Vec<InputMedia>,
    reply: ReplyParameters,
) -> Result<Vec<Message>> {
    let attempts = reply_fallback_candidates(Some(reply));

    for (index, parameters) in attempts.iter().cloned().enumerate() {
        let mut request = bot.send_media_group(destination_chat, media.clone());
        if let Some(thread) = destination_thread {
            request = request.message_thread_id(thread);
        }
        if let Some(parameters) = parameters {
            request = request.reply_parameters(parameters);
        }
        match request.await {
            Ok(messages) => return Ok(messages),
            Err(error)
                if matches!(error, teloxide::RequestError::Api(_))
                    && index + 1 < attempts.len() =>
            {
                tracing::warn!(%error, "Media group with reply/quote failed; retrying with reduced reply context");
            }
            Err(error) => {
                return Err(error.into());
            }
        }
    }
    anyhow::bail!("Telegram media group send returned no messages")
}
async fn send_verification_link(
    bot: &Bot,
    state: &State,
    user: i64,
    purpose: VerificationPurpose,
    reason: Option<&str>,
) -> Result<()> {
    let recently_sent = {
        state
            .verification_sent
            .lock()
            .expect("verification lock")
            .get_mut(user, Instant::now())
            .is_some()
    };
    if recently_sent {
        return Ok(());
    }
    if let Some(base) = &state.verification_url {
        let code = database::issue_verification(
            &state.db,
            user,
            purpose,
            state.config.verification_timeout,
        )
        .await?;
        let url = base.join(&format!("/verify/{code}"))?;
        let intro = match purpose {
            VerificationPurpose::Admission => "请先完成人机验证，再联系管理员。".into(),
            VerificationPurpose::Unblock => format!(
                "您已被暂时封禁（{}）。请完成人机验证以申请解封。",
                reason.unwrap_or("未提供原因")
            ),
        };
        bot.send_message(
            ChatId(user),
            format!("{intro}\n\n网页验证通过后，请点「返回 Telegram 确认」。如果网页加载失败，可用系统浏览器打开。"),
        )
        .reply_markup(InlineKeyboardMarkup::new([[InlineKeyboardButton::url("开始验证", url)]]))
        .await?;
    } else {
        bot.send_message(ChatId(user), "人机验证暂不可用，请稍后重新发送消息。")
            .await?;
    }
    state
        .verification_sent
        .lock()
        .expect("verification lock")
        .insert(user, Instant::now(), ());
    Ok(())
}

async fn hold_for_verification(
    bot: &Bot,
    state: &State,
    user: i64,
    messages: impl IntoIterator<Item = Message>,
) -> Result<()> {
    let now = Instant::now();
    let overflowed = {
        let mut pending = state.pending.lock().expect("pending lock");
        let entry = pending.get_or_insert_with(user, now, || PendingMessages {
            created_at: now,
            messages: Vec::new(),
            overflow_notified: false,
        });
        entry.extend(messages)
    };
    if overflowed {
        bot.send_message(
            ChatId(user),
            "验证前最多暂存 5 条消息；完成验证后，请重新发送未转发的内容。",
        )
        .await?;
    }
    send_verification_link(bot, state, user, VerificationPurpose::Admission, None).await
}

pub async fn message_handler(bot: Bot, msg: Message, state: State) -> Result<()> {
    let Some(sender) = msg.from.as_ref().filter(|sender| !sender.is_bot) else {
        return Ok(());
    };
    if !relayable_message(&msg) {
        return Ok(());
    }
    let id = sender.id.0 as i64;
    let command = message_command(&msg);
    let admin_command = state.config.admin_ids.contains(&id) && is_admin_command(command);
    let verification_confirmation = command == "/start" && verification_code(&msg).is_some();
    if msg.chat.is_private()
        && !admin_command
        && !verification_confirmation
        && enforce_private_rate_limit(&bot, &state, msg.chat.id, id).await?
    {
        return Ok(());
    }
    let _permit = match tokio::time::timeout(
        state.queue_timeout,
        state.workers.clone().acquire_owned(),
    )
    .await
    {
        Ok(Ok(permit)) => permit,
        _ => {
            bot.send_message(
                msg.chat.id,
                "当前消息队列繁忙，这条消息尚未处理，请稍后重新发送。",
            )
            .await?;
            return Ok(());
        }
    };
    if admin_command
        || (msg.chat.id.0 == state.config.forum_group_id && state.config.admin_ids.contains(&id))
    {
        return handle_admin_message(&bot, &msg, &state, id).await;
    }
    if msg.chat.is_private() {
        handle_user_message(&bot, &msg, &state, sender).await?;
    } else if command == "/getid" {
        bot.send_message(msg.chat.id, format!("群组 ID：{}", msg.chat.id.0))
            .await?;
    }
    Ok(())
}

fn message_command(msg: &Message) -> &str {
    msg.text()
        .and_then(|text| text.split_whitespace().next())
        .and_then(|word| word.split('@').next())
        .unwrap_or("")
}

fn relayable_message(message: &Message) -> bool {
    match &message.kind {
        MessageKind::Common(common) => !matches!(
            common.media_kind,
            MediaKind::PaidMedia(_) | MediaKind::Migration(_)
        ),
        MessageKind::Dice(_) => true,
        _ => false,
    }
}

fn verification_code(msg: &Message) -> Option<&str> {
    msg.text()?
        .split_whitespace()
        .nth(1)?
        .strip_prefix("verify_")
}

fn is_admin_command(command: &str) -> bool {
    matches!(
        command,
        "/panel" | "/stats" | "/blacklist" | "/block" | "/unblock"
    )
}

fn rate_limit_decision(state: &State, user: i64) -> RateLimitDecision {
    state
        .limiter
        .lock()
        .expect("rate limiter lock")
        .check_user_rate_limit(user, Instant::now())
}

async fn enforce_private_rate_limit(
    bot: &Bot,
    state: &State,
    chat: ChatId,
    user: i64,
) -> Result<bool> {
    match rate_limit_decision(state, user) {
        RateLimitDecision::Allowed => Ok(false),
        RateLimitDecision::Warning => {
            bot.send_message(
                chat,
                format!(
                    "警告：您发送消息过于频繁，已超过速率限制。\n\n当前规则：每分钟最多 {} 条消息。\n\n这条消息尚未处理，请稍后再试；继续超限将被永久封禁。",
                    state.config.max_messages_per_minute
                ),
            )
            .await?;
            Ok(true)
        }
        RateLimitDecision::Ban => {
            database::rate_limit_ban(&state.db, user, state.bot_id).await?;
            state
                .limiter
                .lock()
                .expect("rate limiter lock")
                .clear_user(user);
            bot.send_message(
                chat,
                "您收到速率警告后仍然超出限制，已被永久封禁。\n\n如有疑问请联系管理员。",
            )
            .await?;
            Ok(true)
        }
    }
}

pub async fn edited_message_handler(bot: Bot, msg: Message, state: State) -> Result<()> {
    let Some(sender) = msg.from.as_ref().filter(|sender| !sender.is_bot) else {
        return Ok(());
    };
    if !relayable_message(&msg) {
        return Ok(());
    }
    let user_id = sender.id.0 as i64;
    if msg.chat.is_private()
        && !state.config.admin_ids.contains(&user_id)
        && enforce_private_rate_limit(&bot, &state, msg.chat.id, user_id).await?
    {
        return Ok(());
    }
    let (mapping, target_chat, target_msg) = if msg.chat.id.0 == state.config.forum_group_id {
        if !state.config.admin_ids.contains(&(sender.id.0 as i64)) {
            return Ok(());
        }
        if replace_album_edit(&state, &msg) {
            return Ok(());
        }
        if msg.media_group_id().is_some()
            && let Some(thread) = msg.thread_id
            && let Some(user) = database::user_for_thread(&state.db, i64::from(thread.0.0)).await?
        {
            wait_for_albums(&state, user.user_id, "admin").await;
        }
        let Some(m) =
            database::mapping_for_admin_message(&state.db, msg.chat.id.0, msg.id.0).await?
        else {
            return Ok(());
        };
        let chat = ChatId(m.user_chat_id);
        let message = MessageId(m.user_message_id);
        (m, chat, message)
    } else if msg.chat.is_private() {
        if replace_album_edit(&state, &msg) {
            return Ok(());
        }
        if msg.media_group_id().is_some() {
            wait_for_albums(&state, user_id, "user").await;
        }
        let Some(m) =
            database::mapping_for_user_message(&state.db, msg.chat.id.0, msg.id.0).await?
        else {
            let mut pending = state.pending.lock().expect("pending lock");
            if let Some(batch) = pending.get_mut(msg.chat.id.0, Instant::now())
                && let Some(original) = batch
                    .messages
                    .iter_mut()
                    .find(|original| original.id == msg.id)
            {
                *original = msg.clone();
            }
            return Ok(());
        };
        let chat = ChatId(m.admin_chat_id);
        let message = MessageId(m.admin_message_id);
        (m, chat, message)
    } else {
        return Ok(());
    };
    if msg.chat.is_private()
        && database::blacklist_status(&state.db, user_id)
            .await?
            .is_some()
    {
        return Ok(());
    }
    for (attempt, network_delay) in [Some(250), Some(750), None].into_iter().enumerate() {
        match edit_copy(&bot, &msg, target_chat, target_msg).await {
            Ok(()) | Err(RequestError::Api(ApiError::MessageNotModified)) => return Ok(()),
            Err(RequestError::RetryAfter(wait)) if attempt < 2 && wait.seconds() <= 5 => {
                tokio::time::sleep(Duration::from_secs(wait.seconds() as u64)).await;
            }
            Err(RequestError::Network(_)) if network_delay.is_some() => {
                tokio::time::sleep(Duration::from_millis(network_delay.unwrap_or_default())).await;
            }
            Err(error) => {
                tracing::warn!(%error, user_id=mapping.user_id, "could not synchronize edited message");
                let notice = ReplyParameters::new(msg.id).allow_sending_without_reply();
                let _ = bot
                    .send_message(msg.chat.id, "这次编辑未能同步，请稍后再次编辑或重新发送。")
                    .reply_parameters(notice)
                    .await;
                return Ok(());
            }
        }
    }
    Ok(())
}

async fn edit_copy(
    bot: &Bot,
    msg: &Message,
    target_chat: ChatId,
    target_msg: MessageId,
) -> Result<(), RequestError> {
    if let Some(text) = msg.text() {
        let mut edit = bot.edit_message_text(target_chat, target_msg, text.to_owned());
        if let Some(entities) = msg.entities() {
            edit = edit.entities(entities.to_vec());
        }
        if let Some(options) = msg.link_preview_options() {
            edit = edit.link_preview_options(options.clone());
        }
        edit.await.map(|_| ())
    } else if let Some(media) = editable_media(msg) {
        bot.edit_message_media(target_chat, target_msg, media)
            .await
            .map(|_| ())
    } else if msg.voice().is_some() || msg.video_note().is_some() {
        let mut edit = bot
            .edit_message_caption(target_chat, target_msg)
            .caption(msg.caption().unwrap_or_default().to_owned())
            .show_caption_above_media(msg.show_caption_above_media());
        if let Some(entities) = msg.caption_entities() {
            edit = edit.caption_entities(entities.to_vec());
        }
        edit.await.map(|_| ())
    } else if let Some(location) = msg.location() {
        if location.live_period.is_none() {
            bot.stop_message_live_location(target_chat, target_msg)
                .await
                .map(|_| ())
        } else {
            let mut edit = bot.edit_message_live_location(
                target_chat,
                target_msg,
                location.latitude,
                location.longitude,
            );
            if let Some(accuracy) = location.horizontal_accuracy {
                edit = edit.horizontal_accuracy(accuracy);
            }
            if let Some(heading) = location.heading {
                edit = edit.heading(heading);
            }
            if let Some(radius) = location.proximity_alert_radius {
                edit = edit.proximity_alert_radius(radius);
            }
            if let Some(period) = location.live_period {
                edit = edit.live_period(period);
            }
            edit.await.map(|_| ())
        }
    } else {
        Ok(())
    }
}

fn editable_media(msg: &Message) -> Option<InputMedia> {
    let mut media = if let Some(photo) = msg.photo().and_then(|sizes| sizes.last()) {
        InputMedia::Photo(InputMediaPhoto::new(InputFile::file_id(
            photo.file.id.clone(),
        )))
    } else if let Some(video) = msg.video() {
        InputMedia::Video(InputMediaVideo::new(InputFile::file_id(
            video.file.id.clone(),
        )))
    } else if let Some(animation) = msg.animation() {
        InputMedia::Animation(InputMediaAnimation::new(InputFile::file_id(
            animation.file.id.clone(),
        )))
    } else if let Some(audio) = msg.audio() {
        InputMedia::Audio(InputMediaAudio::new(InputFile::file_id(
            audio.file.id.clone(),
        )))
    } else {
        let document = msg.document()?;
        InputMedia::Document(InputMediaDocument::new(InputFile::file_id(
            document.file.id.clone(),
        )))
    };

    let caption = msg.caption().map(str::to_owned);
    let caption_entities = msg.caption_entities().map(<[_]>::to_vec);
    match &mut media {
        InputMedia::Photo(item) => {
            item.caption = caption;
            item.caption_entities = caption_entities;
            item.show_caption_above_media = msg.show_caption_above_media();
            item.has_spoiler = msg.has_media_spoiler();
        }
        InputMedia::Video(item) => {
            item.caption = caption;
            item.caption_entities = caption_entities;
            item.show_caption_above_media = msg.show_caption_above_media();
            item.has_spoiler = msg.has_media_spoiler();
            if let Some(video) = msg.video() {
                item.width = u16::try_from(video.width).ok();
                item.height = u16::try_from(video.height).ok();
                item.duration = u16::try_from(video.duration.seconds()).ok();
                item.cover = video
                    .cover
                    .as_ref()
                    .and_then(|photos| photos.last())
                    .map(|photo| InputFile::file_id(photo.file.id.clone()));
                item.start_timestamp = video.start_timestamp;
            }
        }
        InputMedia::Animation(item) => {
            item.caption = caption;
            item.caption_entities = caption_entities;
            item.show_caption_above_media = msg.show_caption_above_media();
            item.has_spoiler = msg.has_media_spoiler();
            if let Some(animation) = msg.animation() {
                item.width = u16::try_from(animation.width).ok();
                item.height = u16::try_from(animation.height).ok();
                item.duration = u16::try_from(animation.duration.seconds()).ok();
            }
        }
        InputMedia::Audio(item) => {
            item.caption = caption;
            item.caption_entities = caption_entities;
            if let Some(audio) = msg.audio() {
                item.duration = u16::try_from(audio.duration.seconds()).ok();
                item.performer = audio.performer.clone();
                item.title = audio.title.clone();
            }
        }
        InputMedia::Document(item) => {
            item.caption = caption;
            item.caption_entities = caption_entities;
        }
    }
    Some(media)
}

fn compatible_media_group(media: &[InputMedia]) -> bool {
    if !(2..=10).contains(&media.len()) {
        return false;
    }
    match media.first() {
        Some(InputMedia::Photo(_) | InputMedia::Video(_)) => media
            .iter()
            .all(|item| matches!(item, InputMedia::Photo(_) | InputMedia::Video(_))),
        Some(InputMedia::Audio(_)) => media
            .iter()
            .all(|item| matches!(item, InputMedia::Audio(_))),
        Some(InputMedia::Document(_)) => media
            .iter()
            .all(|item| matches!(item, InputMedia::Document(_))),
        Some(InputMedia::Animation(_)) | None => false,
    }
}

async fn handle_user_message(
    bot: &Bot,
    msg: &Message,
    state: &State,
    sender: &teloxide::types::User,
) -> Result<()> {
    let id = sender.id.0 as i64;
    let first = &sender.first_name;
    let last = sender.last_name.as_deref();
    let username = sender.username.as_deref();
    let language = sender.language_code.as_deref();
    match message_command(msg) {
        "/getid" => {
            bot.send_message(msg.chat.id, format!("您的用户 ID：{id}"))
                .await?;
            return Ok(());
        }
        "/start" => {
            if let Some(code) = verification_code(msg) {
                return confirm_verification(bot, msg, state, id, code).await;
            }
            let user =
                database::upsert_user(&state.db, id, username, first, last, language).await?;
            let note = if !state.config.verification_enabled {
                ""
            } else if user.is_verified {
                "\n\n你已通过人机验证。"
            } else {
                "\n\n发送第一条消息后，请打开人机验证链接。"
            };
            bot.send_message(
                msg.chat.id,
                format!(
                    "你好，{first}！\n\n发送消息即可联系管理员。{note}\n\n/help 查看可用命令。"
                ),
            )
            .await?;
            return Ok(());
        }
        "/help" => {
            let help = if state.config.admin_ids.contains(&id) {
                "管理员命令：/panel、/block、/unblock、/blacklist、/stats。用户命令：/start、/help、/getid。"
            } else {
                "用户命令：/start、/help、/getid。发送消息即可联系管理员。"
            };
            bot.send_message(msg.chat.id, help).await?;
            return Ok(());
        }
        _ => {}
    }
    let mut user = database::upsert_user(&state.db, id, username, first, last, language).await?;
    if let Some((permanent, reason)) = database::blacklist_status(&state.db, id).await? {
        if permanent {
            bot.send_message(msg.chat.id, "你已被永久封禁，如有疑问请联系管理员。")
                .await?;
            return Ok(());
        }
        if !state.config.auto_unblock_enabled {
            bot.send_message(msg.chat.id, "自动解封功能已禁用，请联系管理员申诉。")
                .await?;
            return Ok(());
        }
        return send_verification_link(bot, state, id, VerificationPurpose::Unblock, Some(&reason))
            .await;
    }
    if !user.is_verified && state.config.verification_enabled {
        return hold_for_verification(bot, state, id, [msg.clone()]).await;
    }
    if !user.is_verified {
        database::set_verified(&state.db, id, true).await?;
    }
    let Some(queued) = forward_pending_messages(bot, state, &mut user).await? else {
        return hold_for_verification(bot, state, id, [msg.clone()]).await;
    };
    if queued > 0 {
        bot.send_message(
            msg.chat.id,
            format!("有 {queued} 条暂存消息尚未送达。请稍后重新发送这条消息。"),
        )
        .await?;
        return Ok(());
    }
    match relay_user_message(bot, msg, state, &user).await {
        Ok(TopicRoute::Active(_)) => {}
        Ok(TopicRoute::VerificationRequired) => {
            return hold_for_verification(bot, state, id, [msg.clone()]).await;
        }
        Err(error) => {
            tracing::warn!(%error, user_id = id, "could not relay user message; queued for retry");
            let created_at = Instant::now();
            state.pending.lock().expect("pending lock").insert(
                id,
                created_at,
                PendingMessages {
                    created_at,
                    messages: vec![msg.clone()],
                    overflow_notified: false,
                },
            );
            bot.send_message(
                msg.chat.id,
                "消息暂未送达。您下次发送消息时，机器人会重试。",
            )
            .await?;
        }
    }
    Ok(())
}

async fn confirm_verification(
    bot: &Bot,
    msg: &Message,
    state: &State,
    user: i64,
    code: &str,
) -> Result<()> {
    let purpose =
        if msg.chat.id.0 == user && state.verification_url.is_some() && turnstile::valid_code(code)
        {
            database::finish_verification(
                &state.db,
                user,
                code,
                state.config.verification_enabled,
                state.config.auto_unblock_enabled,
            )
            .await?
        } else {
            None
        };
    let Some(purpose) = purpose else {
        if !enforce_private_rate_limit(bot, state, msg.chat.id, user).await? {
            bot.send_message(
                msg.chat.id,
                "请使用当前 Telegram 账号完成私聊中最新的人机验证链接。",
            )
            .await?;
        }
        return Ok(());
    };
    state
        .verification_sent
        .lock()
        .expect("verification lock")
        .remove(user, Instant::now());
    if purpose == VerificationPurpose::Unblock {
        state
            .pending
            .lock()
            .expect("pending lock")
            .remove(user, Instant::now());
        bot.send_message(
            msg.chat.id,
            "自助解封成功！请重新发送您要联系管理员的消息。",
        )
        .await?;
        return Ok(());
    }

    let mut user = database::get_user(&state.db, user)
        .await?
        .context("verified user was not found")?;
    let Some(queued) = forward_pending_messages(bot, state, &mut user).await? else {
        return Ok(());
    };
    let text = if queued > 0 {
        format!("验证成功！还有 {queued} 条暂存消息待发送。您下次发送消息时，机器人会重试。")
    } else {
        "验证成功！您可以继续发送消息。".to_owned()
    };
    bot.send_message(msg.chat.id, text).await?;
    Ok(())
}

async fn forward_pending_messages(
    bot: &Bot,
    state: &State,
    user: &mut database::User,
) -> Result<Option<usize>> {
    let Some(mut batch) = state
        .pending
        .lock()
        .expect("pending lock")
        .remove(user.user_id, Instant::now())
    else {
        return Ok(Some(0));
    };
    while let Some(message) = batch.messages.first() {
        let result = match database::blacklist_status(&state.db, user.user_id).await {
            Ok(Some(_)) => return Ok(Some(0)),
            Ok(None) => relay_user_message(bot, message, state, user).await,
            Err(error) => Err(error),
        };
        match result {
            Ok(TopicRoute::Active(thread)) => {
                user.thread_id = Some(thread);
                batch.messages.remove(0);
            }
            Ok(TopicRoute::VerificationRequired) => {
                hold_for_verification(bot, state, user.user_id, batch.messages).await?;
                return Ok(None);
            }
            Err(error) => {
                let remaining = batch.messages.len();
                tracing::warn!(%error, user_id = user.user_id, "could not relay queued messages");
                state.pending.lock().expect("pending lock").insert(
                    user.user_id,
                    batch.created_at,
                    batch,
                );
                return Ok(Some(remaining));
            }
        }
    }
    Ok(Some(0))
}

async fn get_or_create_thread(bot: &Bot, state: &State, user: &database::User) -> Result<i64> {
    if let Some(id) = user.thread_id {
        return Ok(id);
    }
    let forum = ChatId(state.config.forum_group_id);
    let name = format!("{} (ID: {})", user.first_name, user.user_id);
    let topic = bot
        .create_forum_topic(forum, name.chars().take(120).collect::<String>())
        .await?;
    let thread = topic.thread_id.0.0 as i64;
    let assigned = database::assign_thread(&state.db, user.user_id, thread).await;
    if !matches!(assigned, Ok(true)) {
        let current = database::get_user(&state.db, user.user_id)
            .await
            .map(|user| user.and_then(|user| user.thread_id));
        if matches!(current, Ok(Some(id)) if id == thread) {
            tracing::warn!(
                thread,
                "confirmed forum topic was stored after a database error"
            );
        } else {
            if current.is_ok()
                && bot
                    .delete_forum_topic(forum, topic.thread_id)
                    .await
                    .is_err()
            {
                let _ = bot.close_forum_topic(forum, topic.thread_id).await;
            }
            assigned?;
            return current?.context("forum topic assignment was lost");
        }
    }
    if let Err(error) = send_user_card(bot, state, user, forum, thread).await {
        tracing::warn!(%error, thread, "could not send the user card to a saved forum topic");
    }
    Ok(thread)
}

async fn send_user_card(
    bot: &Bot,
    state: &State,
    user: &database::User,
    forum: ChatId,
    thread: i64,
) -> Result<()> {
    let card = format!(
        "用户信息\n\n姓名：{}{}\n用户 ID：{}\n用户名：{}\n首次联系：{}",
        user.first_name,
        user.last_name
            .as_deref()
            .map(|s| format!(" {s}"))
            .unwrap_or_default(),
        user.user_id,
        user.username
            .as_deref()
            .map(|u| format!("@{u}"))
            .unwrap_or_else(|| "未设置".into()),
        chrono::Utc::now().format("%Y-%m-%d %H:%M:%S UTC")
    );
    let blocked = database::blacklist_status(&state.db, user.user_id)
        .await?
        .is_some();
    let mut buttons = vec![user_card_ban_button(user.user_id, blocked)];
    if let Some(username) = user.username.as_deref() {
        buttons.push(InlineKeyboardButton::url(
            "直接联系",
            format!("tg://resolve?domain={username}").parse()?,
        ))
    }
    let markup = InlineKeyboardMarkup::new(vec![buttons]);
    let topic = ThreadId(MessageId(thread as i32));
    let photos = bot
        .get_user_profile_photos(UserId(user.user_id as u64))
        .limit(1)
        .await
        .ok();
    if let Some(photo) = photos.and_then(|photos| {
        photos
            .photos
            .first()
            .and_then(|sizes| sizes.first())
            .cloned()
    }) {
        if bot
            .send_photo(forum, InputFile::file_id(photo.file.id))
            .caption(card.clone())
            .message_thread_id(topic)
            .reply_markup(markup.clone())
            .await
            .is_err()
        {
            bot.send_message(forum, card)
                .message_thread_id(topic)
                .reply_markup(markup)
                .await?;
        }
    } else {
        bot.send_message(forum, card)
            .message_thread_id(topic)
            .reply_markup(markup)
            .await?;
    }
    Ok(())
}

async fn relay_user_message(
    bot: &Bot,
    msg: &Message,
    state: &State,
    mut user: &database::User,
) -> Result<TopicRoute> {
    let current;
    if msg.media_group_id().is_none() {
        wait_for_albums(state, user.user_id, "user").await;
        current = database::get_user(&state.db, user.user_id)
            .await?
            .context("could not reload user after album delivery")?;
        user = &current;
    }
    if state.config.verification_enabled && !user.is_verified {
        return Ok(TopicRoute::VerificationRequired);
    }
    let mut thread = get_or_create_thread(bot, state, user).await?;
    if let Some(group) = msg.media_group_id() {
        schedule_album(
            bot,
            state,
            msg,
            AlbumRoute {
                user_id: user.user_id,
                thread,
                side: "user",
            },
            group.to_string(),
        );
        return Ok(TopicRoute::Active(thread));
    }
    let forum = ChatId(state.config.forum_group_id);
    if let Some(existing) =
        database::mapping_for_user_message(&state.db, msg.chat.id.0, msg.id.0).await?
    {
        anyhow::ensure!(
            existing.user_id == user.user_id,
            "message endpoint already belongs to another user"
        );
        return Ok(TopicRoute::Active(thread));
    }
    let reply = build_reply_parameters(msg, state, user.user_id, "user").await?;
    let mut copied = copy_message_with_reply_fallback(
        bot,
        msg.chat.id,
        msg.id,
        forum,
        Some(ThreadId(MessageId(thread as i32))),
        reply,
    )
    .await;
    if let Err(error) = &copied {
        let error_text = request_error_text(error);
        match recover_user_topic(bot, state, user.user_id, thread, &error_text).await? {
            Some(TopicRoute::Active(recovered)) => {
                thread = recovered;
                copied = copy_message_with_reply_fallback(
                    bot,
                    msg.chat.id,
                    msg.id,
                    forum,
                    Some(ThreadId(MessageId(thread as i32))),
                    build_reply_parameters(msg, state, user.user_id, "user").await?,
                )
                .await;
            }
            Some(TopicRoute::VerificationRequired) => return Ok(TopicRoute::VerificationRequired),
            None => {}
        }
    }
    let copied = copied.map_err(|error| anyhow::anyhow!(error))?;
    let mapping = Mapping {
        user_id: user.user_id,
        user_chat_id: msg.chat.id.0,
        user_message_id: msg.id.0,
        admin_chat_id: forum.0,
        admin_message_id: copied.0,
        thread_id: thread,
        origin_side: "user".into(),
    };
    persist_copies(bot, state, &[mapping]).await?;
    Ok(TopicRoute::Active(thread))
}

async fn persist_copies(bot: &Bot, state: &State, mappings: &[Mapping]) -> Result<()> {
    if let Err(error) = database::save_mappings(&state.db, mappings).await {
        if database::mappings_persisted(&state.db, mappings)
            .await
            .unwrap_or(false)
        {
            tracing::warn!(%error, "mapping commit acknowledgement was lost; verified saved mappings");
        } else {
            for mapping in mappings {
                let (chat, message) = if mapping.origin_side == "user" {
                    (mapping.admin_chat_id, mapping.admin_message_id)
                } else {
                    (mapping.user_chat_id, mapping.user_message_id)
                };
                let _ = bot.delete_message(ChatId(chat), MessageId(message)).await;
            }
            return Err(error);
        }
    }
    Ok(())
}

async fn show_admin_panel(bot: &Bot, state: &State, chat: ChatId) -> Result<()> {
    let (users, blocked) = database::counts(&state.db).await?;
    let text = format!("管理面板\n\n用户数：{users}\n黑名单：{blocked}");
    let keyboard = InlineKeyboardMarkup::new(vec![vec![
        InlineKeyboardButton::callback("用户列表", "panel:users:1"),
        InlineKeyboardButton::callback("黑名单", "panel:blacklist:1"),
    ]]);
    bot.send_message(chat, text).reply_markup(keyboard).await?;
    Ok(())
}

async fn show_blacklist_page(bot: &Bot, state: &State, chat: ChatId, page: usize) -> Result<()> {
    let page = page.max(1);
    let (rows, total) = database::blacklist_page(&state.db, page, 5).await?;
    let pages = ((total + 4) / 5).max(1) as usize;
    let mut lines = vec![format!("黑名单（第 {page}/{pages} 页，共 {total} 人）")];
    let mut keyboard = Vec::new();
    for (id, name, username, reason, permanent) in rows {
        lines.push(format!(
            "{name}{} ({id}) — {}\n原因：{reason}",
            username.map(|s| format!(" (@{s})")).unwrap_or_default(),
            if permanent { "永久" } else { "临时" }
        ));
        keyboard.push(vec![InlineKeyboardButton::callback(
            format!("解封 {name}"),
            format!("panel:unblock:{id}"),
        )]);
    }
    add_page_navigation(&mut keyboard, "blacklist", page, pages);
    bot.send_message(chat, lines.join("\n\n"))
        .reply_markup(InlineKeyboardMarkup::new(keyboard))
        .await?;
    Ok(())
}
async fn show_users_page(bot: &Bot, state: &State, chat: ChatId, page: usize) -> Result<()> {
    let page = page.max(1);
    let (rows, total) = database::users_page(&state.db, page, 5).await?;
    let pages = ((total + 4) / 5).max(1) as usize;
    let mut lines = vec![format!("所有用户（第 {page}/{pages} 页，共 {total} 人）")];
    let mut keyboard = Vec::new();
    for (id, name, username, blocked, messages) in rows {
        lines.push(format!(
            "{name}{} ({id}) — {} — 消息 {messages}",
            username.map(|u| format!(" @{u}")).unwrap_or_default(),
            if blocked { "已封禁" } else { "正常" }
        ));
        keyboard.push(vec![InlineKeyboardButton::callback(
            format!("查看 {name}"),
            format!("panel:user:{id}"),
        )]);
    }
    add_page_navigation(&mut keyboard, "users", page, pages);
    bot.send_message(chat, lines.join("\n\n"))
        .reply_markup(InlineKeyboardMarkup::new(keyboard))
        .await?;
    Ok(())
}

fn add_page_navigation(
    keyboard: &mut Vec<Vec<InlineKeyboardButton>>,
    list: &str,
    page: usize,
    pages: usize,
) {
    let mut nav = Vec::new();
    if page > 1 {
        nav.push(InlineKeyboardButton::callback(
            "上一页",
            format!("panel:{list}:{}", page - 1),
        ));
    }
    if page < pages {
        nav.push(InlineKeyboardButton::callback(
            "下一页",
            format!("panel:{list}:{}", page + 1),
        ));
    }
    if !nav.is_empty() {
        keyboard.push(nav)
    }
    keyboard.push(vec![InlineKeyboardButton::callback(
        "返回管理面板",
        "panel:menu",
    )]);
}

async fn panel_callback(
    bot: &Bot,
    q: &CallbackQuery,
    state: &State,
    user: i64,
    data: &str,
) -> Result<bool> {
    if !state.config.admin_ids.contains(&user) {
        bot.answer_callback_query(q.id.clone())
            .text("只有管理员可以使用此功能。")
            .show_alert(true)
            .await?;
        return Ok(true);
    }
    bot.answer_callback_query(q.id.clone()).await?;
    let chat = q
        .message
        .as_ref()
        .map(|m| m.chat().id)
        .unwrap_or(ChatId(user));
    if data == "panel:menu" {
        show_admin_panel(bot, state, chat).await?
    } else if data == "panel:stats" {
        let (users, blocked) = database::counts(&state.db).await?;
        bot.send_message(
            chat,
            format!("机器人统计\n用户数：{users}\n黑名单：{blocked}"),
        )
        .reply_markup(InlineKeyboardMarkup::new(vec![
            vec![
                InlineKeyboardButton::callback("用户列表", "panel:users:1"),
                InlineKeyboardButton::callback("黑名单", "panel:blacklist:1"),
            ],
            vec![InlineKeyboardButton::callback("返回", "panel:menu")],
        ]))
        .await?;
    } else if let Some(page) = data
        .strip_prefix("panel:blacklist:")
        .and_then(|s| s.parse::<usize>().ok())
    {
        show_blacklist_page(bot, state, chat, page).await?
    } else if let Some(page) = data
        .strip_prefix("panel:users:")
        .and_then(|s| s.parse::<usize>().ok())
    {
        show_users_page(bot, state, chat, page).await?
    } else if let Some(id) = data
        .strip_prefix("panel:unblock:")
        .and_then(|s| s.parse::<i64>().ok())
    {
        database::unblacklist(&state.db, id).await?;
        let _ = bot
            .send_message(ChatId(id), "管理员已解除对您的封禁。")
            .await;
        bot.send_message(chat, format!("用户 {id} 已解封。"))
            .await?;
        show_blacklist_page(bot, state, chat, 1).await?
    } else if let Some(id) = data
        .strip_prefix("panel:user:")
        .and_then(|s| s.parse::<i64>().ok())
    {
        if let Some(user) = database::get_user(&state.db, id).await? {
            let blocked = database::blacklist_status(&state.db, id).await?.is_some();
            let keyboard = InlineKeyboardMarkup::new(vec![vec![
                user_card_ban_button(id, blocked),
                InlineKeyboardButton::callback("返回用户列表", "panel:users:1"),
            ]]);
            bot.send_message(chat, panel_user_text(&user, blocked))
                .reply_markup(keyboard)
                .await?;
        }
    } else {
        show_admin_panel(bot, state, chat).await?;
    }
    Ok(true)
}

fn panel_user_text(user: &database::User, blocked: bool) -> String {
    format!(
        "用户：{}{}\nID：{}\n用户名：{}\n状态：{}",
        user.first_name,
        user.last_name
            .as_deref()
            .map(|n| format!(" {n}"))
            .unwrap_or_default(),
        user.user_id,
        user.username
            .as_deref()
            .map(|n| format!("@{n}"))
            .unwrap_or_else(|| "未设置".into()),
        if blocked { "已封禁" } else { "正常" }
    )
}

async fn handle_admin_message(bot: &Bot, msg: &Message, state: &State, sender: i64) -> Result<()> {
    if !state.config.admin_ids.contains(&sender) || msg.from.as_ref().is_some_and(|u| u.is_bot) {
        return Ok(());
    }
    let command = message_command(msg);
    if let Some(text) = msg.text() {
        if command == "/getid" {
            bot.send_message(msg.chat.id, format!("群组 ID：{}", msg.chat.id.0))
                .await?;
            return Ok(());
        }
        if command == "/start" {
            bot.send_message(
                msg.chat.id,
                "机器人正在运行。管理员命令：/help、/panel、/block、/unblock、/stats、/blacklist。",
            )
            .await?;
            return Ok(());
        }
        if command == "/panel" {
            show_admin_panel(bot, state, msg.chat.id).await?;
            return Ok(());
        }
        if command == "/help" {
            bot.send_message(
                msg.chat.id,
                "可用命令：/panel、/getid、/block <用户ID> [原因]、/unblock <用户ID>、/blacklist、/stats。",
            )
            .await?;
            return Ok(());
        }
        if command == "/stats" {
            let (users, blocked) = database::counts(&state.db).await?;
            bot.send_message(
                msg.chat.id,
                format!("机器人统计数据\n总用户数：{users}\n黑名单用户数：{blocked}"),
            )
            .reply_markup(InlineKeyboardMarkup::new(vec![vec![
                InlineKeyboardButton::callback("用户列表", "panel:users:1"),
                InlineKeyboardButton::callback("黑名单", "panel:blacklist:1"),
            ]]))
            .await?;
            return Ok(());
        }
        if command == "/blacklist" {
            show_blacklist_page(bot, state, msg.chat.id, 1).await?;
            return Ok(());
        }
        if command == "/block" {
            let mut parts = text.split_whitespace();
            let _ = parts.next();
            let thread = msg.thread_id.map(|t| t.0.0 as i64);
            let parsed_id = parts.next().and_then(|s| s.parse::<i64>().ok());
            let (target, permanent, reason) = if let Some(thread) = thread {
                if let Some(user) = database::user_for_thread(&state.db, thread).await? {
                    (user.user_id, true, parts.collect::<Vec<_>>().join(" "))
                } else {
                    bot.send_message(msg.chat.id, "无法找到该话题对应的用户。")
                        .await?;
                    return Ok(());
                }
            } else if let Some(id) = parsed_id {
                (id, false, parts.collect::<Vec<_>>().join(" "))
            } else {
                bot.send_message(
                    msg.chat.id,
                    "用法：/block <用户ID> [原因]；也可在用户话题中使用 /block。",
                )
                .await?;
                return Ok(());
            };
            database::blacklist(
                &state.db,
                target,
                if reason.is_empty() { "无" } else { &reason },
                sender,
                permanent,
            )
            .await?;
            let _ = bot
                .send_message(
                    ChatId(target),
                    if permanent {
                        "管理员已永久封禁您的账号。"
                    } else {
                        "管理员已暂时封禁您的账号。"
                    },
                )
                .await;
            bot.send_message(
                msg.chat.id,
                format!(
                    "用户 {target} 已被{}封禁。",
                    if permanent { "永久" } else { "临时" }
                ),
            )
            .await?;
            return Ok(());
        }
        if command == "/unblock" {
            let id = text
                .split_whitespace()
                .nth(1)
                .and_then(|s| s.parse::<i64>().ok());
            if let Some(id) = id {
                database::unblacklist(&state.db, id).await?;
                let _ = bot
                    .send_message(ChatId(id), "管理员已解除对您的封禁。")
                    .await;
                bot.send_message(msg.chat.id, format!("用户 {id} 已解封。"))
                    .await?;
            } else {
                bot.send_message(msg.chat.id, "用法：/unblock <用户ID>")
                    .await?;
            }
            return Ok(());
        }
    }
    let Some(thread) = msg.thread_id.map(|x| x.0.0 as i64) else {
        return Ok(());
    };
    let Some(user) = database::user_for_thread(&state.db, thread).await? else {
        return Ok(());
    };
    if let Some(group) = msg.media_group_id() {
        schedule_album(
            bot,
            state,
            msg,
            AlbumRoute {
                user_id: user.user_id,
                thread,
                side: "admin",
            },
            group.to_string(),
        );
        return Ok(());
    }
    wait_for_albums(state, user.user_id, "admin").await;
    if let Some(existing) =
        database::mapping_for_admin_message(&state.db, msg.chat.id.0, msg.id.0).await?
    {
        anyhow::ensure!(
            existing.user_id == user.user_id,
            "message endpoint already belongs to another user"
        );
        return Ok(());
    }
    let target = ChatId(user.user_id);
    let reply = build_reply_parameters(msg, state, user.user_id, "admin").await?;
    let copied =
        copy_message_with_reply_fallback(bot, msg.chat.id, msg.id, target, None, reply).await?;
    let mapping = Mapping {
        user_id: user.user_id,
        user_chat_id: user.user_id,
        user_message_id: copied.0,
        admin_chat_id: msg.chat.id.0,
        admin_message_id: msg.id.0,
        thread_id: thread,
        origin_side: "admin".into(),
    };
    persist_copies(bot, state, &[mapping]).await
}

async fn wait_for_albums(state: &State, user_id: i64, side: &'static str) {
    let latest = state
        .albums
        .lock()
        .expect("album buffer lock")
        .tails
        .get(&(user_id, side))
        .cloned();
    if let Some(mut latest) = latest {
        let _ = latest.changed().await;
    }
}

fn replace_album_edit(state: &State, message: &Message) -> bool {
    let mut buffers = state.albums.lock().expect("album buffer lock");
    for ((chat, _), batch) in &mut buffers.groups {
        if *chat == message.chat.id.0
            && let Some(item) = batch.items.iter_mut().find(|item| item.id == message.id)
        {
            *item = message.clone();
            batch.updated = Instant::now();
            return true;
        }
    }
    false
}

fn schedule_album(bot: &Bot, state: &State, msg: &Message, route: AlbumRoute, group: String) {
    let key = (msg.chat.id.0, group);
    let sequence = (route.user_id, route.side);
    let (done, current) = watch::channel(());
    let previous = {
        let mut buffers = state.albums.lock().expect("album buffer lock");
        if let Some(batch) = buffers.groups.get_mut(&key) {
            if !batch.items.iter().any(|message| message.id == msg.id) {
                batch.items.push(msg.clone());
                batch.updated = Instant::now();
            }
            return;
        }
        buffers.groups.insert(
            key.clone(),
            AlbumBatch {
                items: vec![msg.clone()],
                updated: Instant::now(),
            },
        );
        buffers.tails.insert(sequence, current.clone())
    };
    let bot = bot.clone();
    let state = state.clone();
    tokio::spawn(async move {
        if let Some(mut previous) = previous {
            let _ = previous.changed().await;
        }
        let messages = loop {
            let wait = {
                let mut buffers = state.albums.lock().expect("album buffer lock");
                let wait = Duration::from_millis(900)
                    .saturating_sub(buffers.groups[&key].updated.elapsed());
                if wait.is_zero() {
                    break buffers.groups.remove(&key).expect("active album").items;
                }
                wait
            };
            tokio::time::sleep(wait).await;
        };
        if let Err(error) = relay_album(&bot, &state, messages, route).await {
            tracing::warn!(%error, user_id = route.user_id, "could not relay album");
        }
        let mut buffers = state.albums.lock().expect("album buffer lock");
        if buffers
            .tails
            .get(&sequence)
            .is_some_and(|tail| tail.same_channel(&current))
        {
            buffers.tails.remove(&sequence);
        }
        drop(done);
    });
}

async fn relay_album(
    bot: &Bot,
    state: &State,
    mut messages: Vec<Message>,
    route: AlbumRoute,
) -> Result<()> {
    let AlbumRoute {
        user_id,
        mut thread,
        side,
    } = route;
    messages.sort_by_key(|message| message.id.0);
    if side == "user" {
        if database::blacklist_status(&state.db, user_id)
            .await?
            .is_some()
        {
            return Ok(());
        }
        let Some(user) = database::get_user(&state.db, user_id).await? else {
            return Ok(());
        };
        if state.config.verification_enabled && !user.is_verified {
            return hold_for_verification(bot, state, user_id, messages).await;
        }
        thread = get_or_create_thread(bot, state, &user).await?;
    }
    let source_chat = messages[0].chat.id;
    let target = if side == "user" {
        ChatId(state.config.forum_group_id)
    } else {
        ChatId(user_id)
    };
    let mut existing = Vec::with_capacity(messages.len());
    for message in &messages {
        let mapping = if side == "user" {
            database::mapping_for_user_message(&state.db, source_chat.0, message.id.0).await
        } else {
            database::mapping_for_admin_message(&state.db, source_chat.0, message.id.0).await
        };
        existing.push(mapping?);
    }
    if existing.iter().any(Option::is_some) {
        if existing.iter().all(|mapping| {
            mapping
                .as_ref()
                .is_some_and(|mapping| mapping.user_id == user_id)
        }) {
            return Ok(());
        }
        anyhow::bail!("album has only a partial or conflicting message mapping");
    }

    let reply = build_reply_parameters(&messages[0], state, user_id, side).await?;
    let mut copied = None;
    if let Some(reply) = reply {
        let media = messages
            .iter()
            .map(editable_media)
            .collect::<Option<Vec<_>>>();
        if let Some(media) = media.filter(|media| compatible_media_group(media)) {
            match send_media_group_with_reply_fallback(
                bot,
                target,
                (side == "user").then_some(ThreadId(MessageId(thread as i32))),
                media,
                reply,
            )
            .await
            {
                Ok(sent) => copied = Some(sent.into_iter().map(|message| message.id).collect()),
                Err(error) => {
                    tracing::warn!(%error, "could not rebuild album with reply context; retrying as a source-message copy")
                }
            }
        }
    }
    let copied = match copied {
        Some(copied) => copied,
        None => {
            let ids = messages
                .iter()
                .map(|message| message.id)
                .collect::<Vec<_>>();
            let request = bot.copy_messages(target, source_chat, ids.clone());
            let request = if side == "user" {
                request.message_thread_id(ThreadId(MessageId(thread as i32)))
            } else {
                request
            };
            let mut result = request.await;
            if side == "user"
                && let Err(error) = &result
            {
                match recover_user_topic(bot, state, user_id, thread, &error.to_string()).await? {
                    Some(TopicRoute::Active(recovered)) => {
                        thread = recovered;
                        result = bot
                            .copy_messages(target, source_chat, ids)
                            .message_thread_id(ThreadId(MessageId(thread as i32)))
                            .await;
                    }
                    Some(TopicRoute::VerificationRequired) => {
                        return hold_for_verification(bot, state, user_id, messages).await;
                    }
                    None => {}
                }
            }
            result?
        }
    };
    if copied.len() != messages.len() {
        tracing::warn!(
            expected = messages.len(),
            actual = copied.len(),
            "Telegram returned an incomplete album copy"
        );
        for id in copied {
            let _ = bot.delete_message(target, id).await;
        }
        return Ok(());
    }
    let mappings: Vec<_> = messages
        .iter()
        .zip(&copied)
        .map(|(source, dest)| {
            let (user_chat_id, user_message_id, admin_chat_id, admin_message_id) = if side == "user"
            {
                (source_chat.0, source.id.0, target.0, dest.0)
            } else {
                (target.0, dest.0, source_chat.0, source.id.0)
            };
            Mapping {
                user_id,
                user_chat_id,
                user_message_id,
                admin_chat_id,
                admin_message_id,
                thread_id: thread,
                origin_side: side.into(),
            }
        })
        .collect();
    persist_copies(bot, state, &mappings).await
}

fn user_card_ban_button(user: i64, blocked: bool) -> InlineKeyboardButton {
    let (label, action) = if blocked {
        ("解封", "unban")
    } else {
        ("封禁", "ban")
    };
    InlineKeyboardButton::callback(label, format!("usercard_{action}_{user}"))
}

fn user_card_ban_action(data: &str) -> Option<(i64, Option<bool>)> {
    let (action, user) = data.strip_prefix("usercard_")?.split_once('_')?;
    let blocked = match action {
        "ban" => Some(true),
        "unban" => Some(false),
        "block" => None, // Old cards used the same callback for both labels.
        _ => return None,
    };
    Some((user.parse().ok()?, blocked))
}

async fn user_card_ban_callback(
    bot: &Bot,
    q: &CallbackQuery,
    state: &State,
    target: i64,
    requested: Option<bool>,
) -> Result<()> {
    let admin = q.from.id.0 as i64;
    if !state.config.admin_ids.contains(&admin) {
        bot.answer_callback_query(q.id.clone())
            .text("只有管理员可以执行此操作。")
            .show_alert(true)
            .await?;
        return Ok(());
    }
    let Some((message, markup)) = q
        .regular_message()
        .and_then(|message| message.reply_markup().map(|markup| (message, markup)))
    else {
        bot.answer_callback_query(q.id.clone())
            .text("用户卡片已失效，请重新打开用户详情。")
            .show_alert(true)
            .await?;
        return Ok(());
    };

    let requested = requested.or_else(|| {
        let clicked = q.data.as_deref()?;
        markup
            .inline_keyboard
            .iter()
            .flatten()
            .find_map(|button| match &button.kind {
                InlineKeyboardButtonKind::CallbackData(data) if data == clicked => {
                    match button.text.as_str() {
                        "封禁" => Some(true),
                        "解除封禁" | "解封" => Some(false),
                        _ => None,
                    }
                }
                _ => None,
            })
    });
    let changed = if let Some(blocked) = requested {
        database::set_card_blacklist(&state.db, target, admin, blocked).await?
    } else {
        false
    };
    let blocked = database::blacklist_status(&state.db, target)
        .await?
        .is_some();
    let mut updated_markup = markup.clone();
    let mut in_panel = false;
    for button in updated_markup.inline_keyboard.iter_mut().flatten() {
        if let InlineKeyboardButtonKind::CallbackData(data) = &button.kind {
            if user_card_ban_action(data).is_some_and(|(id, _)| id == target) {
                *button = user_card_ban_button(target, blocked);
            } else if data == "panel:users:1" {
                in_panel = true;
            }
        }
    }

    let edited = if in_panel && let Some(user) = database::get_user(&state.db, target).await? {
        bot.edit_message_text(message.chat.id, message.id, panel_user_text(&user, blocked))
            .reply_markup(updated_markup)
            .await
    } else {
        bot.edit_message_reply_markup(message.chat.id, message.id)
            .reply_markup(updated_markup)
            .await
    };
    let mut answer = bot.answer_callback_query(q.id.clone());
    if let Err(error) = edited
        && !matches!(error, RequestError::Api(ApiError::MessageNotModified))
    {
        tracing::warn!(%error, target, "could not refresh user card");
        answer = answer
            .text("按钮刷新失败，请在管理面板重新打开用户详情查看状态。")
            .show_alert(true);
    } else {
        answer = answer.text(match (requested, changed, blocked) {
            (None, _, _) => "按钮已更新，请点击新版按钮。",
            (Some(true), true, _) => "用户已永久封禁。",
            (Some(false), true, _) => "用户已解封。",
            (_, _, true) => "该用户当前已封禁。",
            (_, _, false) => "该用户当前已解封。",
        });
    }
    let answered = answer.await;
    if let Some(blocked) = requested
        && changed
    {
        let _ = bot
            .send_message(
                ChatId(target),
                if blocked {
                    "管理员已永久封禁您的账号。"
                } else {
                    "管理员已解除对您的封禁。"
                },
            )
            .await;
    }
    answered?;
    Ok(())
}

pub async fn callback_handler(bot: Bot, q: CallbackQuery, state: State) -> Result<()> {
    let Some(data) = q.data.as_deref() else {
        return Ok(());
    };
    if data.starts_with("panel:") {
        panel_callback(&bot, &q, &state, q.from.id.0 as i64, data).await?;
        return Ok(());
    }
    if let Some((target, requested)) = user_card_ban_action(data) {
        return user_card_ban_callback(&bot, &q, &state, target, requested).await;
    }
    let text = if ["v:", "verify:", "unblock_"]
        .iter()
        .any(|prefix| data.starts_with(prefix))
    {
        "旧验证按钮已失效，请回到私聊重新发送消息。"
    } else {
        "此按钮已失效，请发送 /help 查看当前功能。"
    };
    bot.answer_callback_query(q.id).text(text).await?;
    Ok(())
}

#[cfg(test)]
mod properties;

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #[test]
        fn pending_messages_keep_the_first_five_unique_ids_in_order(
            ids in prop::collection::vec(1i32..100, 0..200),
        ) {
            let mut pending = PendingMessages { created_at: Instant::now(), messages: Vec::new(), overflow_notified: false };
            let mut expected = std::collections::BTreeSet::new();
            let mut notifications = 0;
            for id in ids {
                expected.insert(id);
                let mut message = test_message();
                message.id = MessageId(id);
                notifications += usize::from(pending.extend([message]));
                let actual: Vec<_> = pending.messages.iter().map(|message| message.id.0).collect();
                prop_assert_eq!(actual, expected.iter().copied().take(5).collect::<Vec<_>>());
                prop_assert_eq!(notifications, usize::from(expected.len() > 5));
            }
        }

        #[test]
        fn reply_fallback_preserves_destination_until_the_final_attempt(
            message_id in 1i32..i32::MAX, text in ".{1,50}", position in any::<u32>(),
        ) {
            let quote: teloxide::types::TextQuote = serde_json::from_value(serde_json::json!({
                "text": text, "position": position, "is_manual": true,
                "entities": [{"type": "bold", "offset": 0, "length": text.encode_utf16().count()}]
            })).unwrap();
            let mut reply = ReplyParameters::new(MessageId(message_id)).allow_sending_without_reply();
            add_quote(&mut reply, Some(&quote));
            let attempts = reply_fallback_candidates(Some(reply.clone()));
            prop_assert_eq!(attempts[0].as_ref(), Some(&reply));
            let reduced = attempts[1].as_ref().unwrap();
            prop_assert_eq!(reduced.message_id, MessageId(message_id));
            prop_assert_eq!(reduced.allow_sending_without_reply, Some(true));
            prop_assert!(reduced.quote.is_none() && reduced.quote_entities.is_none() && reduced.quote_position.is_none());
            prop_assert!(attempts[2].is_none());
        }

        #[test]
        fn moderation_buttons_encode_the_requested_state(user in 1i64..i64::MAX, blocked in any::<bool>()) {
            let button = user_card_ban_button(user, blocked);
            prop_assert_eq!(button.text, if blocked { "解封" } else { "封禁" });
            let InlineKeyboardButtonKind::CallbackData(data) = button.kind else { unreachable!() };
            prop_assert_eq!(user_card_ban_action(&data), Some((user, Some(!blocked))));
        }

        #[test]
        fn media_group_rules_hold_for_arbitrary_combinations(kinds in prop::collection::vec(0u8..5, 0..15)) {
            let media: Vec<_> = kinds.iter().map(|kind| {
                let file = InputFile::file_id("fixture".into());
                match kind {
                    0 => InputMedia::Photo(InputMediaPhoto::new(file)),
                    1 => InputMedia::Video(InputMediaVideo::new(file)),
                    2 => InputMedia::Audio(InputMediaAudio::new(file)),
                    3 => InputMedia::Document(InputMediaDocument::new(file)),
                    _ => InputMedia::Animation(InputMediaAnimation::new(file)),
                }
            }).collect();
            let categories: std::collections::HashSet<_> = kinds.iter().map(|kind| if *kind <= 1 { 0 } else { *kind }).collect();
            let expected = (2..=10).contains(&kinds.len()) && categories.len() == 1 && !categories.contains(&4);
            prop_assert_eq!(compatible_media_group(&media), expected);
        }

        #[test]
        fn topic_error_detection_accepts_case_variants(
            marker in prop::sample::select(vec!["topic_closed", "topic not found", "message thread is closed", "message thread not found"]),
            uppercase in any::<bool>(),
        ) {
            let error = format!("Bad Request: {}", if uppercase { marker.to_uppercase() } else { marker.to_owned() });
            prop_assert_eq!(is_closed_forum_topic_error(&error), marker.contains("closed"));
            prop_assert_eq!(is_missing_forum_topic_error(&error), marker.contains("not found"));
        }

        #[test]
        fn command_suffixes_are_not_moderation_commands(suffix in "[a-z]{1,20}") {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async {
                    let state = test_state();
                    state.db.close().await;
                    for command in ["/block", "/unblock", "/panel", "/blacklist", "/stats"] {
                        let message: Message = serde_json::from_value(serde_json::json!({
                            "message_id": 1, "date": 1,
                            "chat": {"id": -100, "type": "supergroup", "title": "Fixture", "is_forum": true},
                            "from": {"id": 999, "is_bot": false, "first_name": "Admin"},
                            "text": format!("{command}{suffix} 123"),
                        })).unwrap();
                        // With no topic, an ordinary message must cause neither database nor API actions.
                        // The closed pool makes any accidental moderation dispatch fail immediately.
                        assert!(message_handler(Bot::new("fixture"), message, state.clone()).await.is_ok());
                    }
                });
        }
    }

    pub(super) fn test_state() -> State {
        let config = Config {
            bot_token: "fixture".into(),
            forum_group_id: -100,
            admin_ids: vec![999],
            database_path: String::new(),
            verification_enabled: true,
            verification_timeout: 300,
            max_messages_per_minute: 30,
            max_workers: 5,
            queue_timeout_seconds: 30,
            auto_unblock_enabled: true,
        };
        let db = sqlx::sqlite::SqlitePoolOptions::new()
            .connect_lazy("sqlite::memory:")
            .unwrap();
        State::new(db, config, 9, None)
    }

    pub(super) fn test_message() -> Message {
        serde_json::from_value(serde_json::json!({
            "message_id": 1, "date": 1,
            "chat": {"id": 1, "type": "private", "first_name": "Example"},
            "from": {"id": 1, "is_bot": false, "first_name": "Example"},
            "text": "pending"
        }))
        .unwrap()
    }

    #[tokio::test]
    #[ignore = "manual benchmark, run with --release --ignored --nocapture"]
    async fn benchmark_pending_updates() {
        let message = test_message();
        let state = test_state();
        for user in 1..=50_000 {
            let now = Instant::now();
            state.pending.lock().unwrap().insert(
                user,
                now,
                PendingMessages {
                    created_at: now,
                    messages: vec![message.clone()],
                    overflow_notified: false,
                },
            );
            state
                .verification_sent
                .lock()
                .unwrap()
                .insert(user, now, ());
        }
        let bot = Bot::new("fixture");
        let start = Instant::now();
        for user in 1..=1000 {
            hold_for_verification(&bot, &state, user, [message.clone()])
                .await
                .unwrap();
        }
        println!(
            "pending/50000: {:.2} us/op (1000 updates)",
            start.elapsed().as_secs_f64() * 1e6 / 1000.0
        );
    }

    #[tokio::test]
    async fn expired_pending_messages_are_discarded_before_delivery() {
        let state = test_state();
        state.db.close().await;
        let created_at = Instant::now() - Duration::from_secs(301);
        state.pending.lock().unwrap().insert(
            1,
            created_at,
            PendingMessages {
                created_at,
                messages: vec![test_message()],
                overflow_notified: false,
            },
        );
        let mut user = database::User {
            user_id: 1,
            first_name: "Example".into(),
            username: None,
            last_name: None,
            is_verified: true,
            thread_id: Some(100),
        };
        let result = forward_pending_messages(&Bot::new("fixture"), &state, &mut user).await;
        assert!(
            matches!(result, Ok(Some(0))),
            "expired messages reached the delivery path: {result:?}"
        );
    }

    #[test]
    fn recognizes_forum_topic_errors_without_matching_unrelated_errors() {
        assert!(is_closed_forum_topic_error("Bad Request: TOPIC_CLOSED"));
        assert!(is_closed_forum_topic_error(
            "Bad Request: message thread is closed"
        ));
        assert!(is_missing_forum_topic_error(
            "Bad Request: message thread not found"
        ));
        assert!(!is_missing_forum_topic_error(
            "Bad Request: message to copy not found"
        ));
        assert!(!is_closed_forum_topic_error(
            "Forbidden: bot was blocked by the user"
        ));
    }

    #[test]
    fn quoted_replies_keep_quote_entities_position_and_fallback_reply_id() {
        let quote = teloxide::types::TextQuote {
            text: "quoted words".into(),
            entities: Vec::new(),
            position: 7,
            is_manual: true,
        };
        let mut mapped = ReplyParameters::new(MessageId(29)).allow_sending_without_reply();
        add_quote(&mut mapped, Some(&quote));
        assert_eq!(mapped.message_id, MessageId(29));
        assert_eq!(mapped.quote.as_deref(), Some("quoted words"));
        assert_eq!(mapped.quote_position, Some(7));
        assert_eq!(mapped.allow_sending_without_reply, Some(true));

        let external = external_reply_parameters(ChatId(-1007), MessageId(88), Some(&quote));
        assert_eq!(external.message_id, MessageId(88));
        assert_eq!(external.chat_id, Some(ChatId(-1007).into()));
        assert_eq!(external.quote.as_deref(), Some("quoted words"));
        assert_eq!(external.quote_position, Some(7));
        assert_eq!(external.allow_sending_without_reply, None);
    }

    #[test]
    fn reply_failures_drop_quote_then_reply_instead_of_losing_the_message() {
        let quoted = ReplyParameters::new(MessageId(5))
            .quote("quoted".into())
            .allow_sending_without_reply();
        let candidates = reply_fallback_candidates(Some(quoted));
        assert_eq!(candidates.len(), 3);
        assert_eq!(
            candidates[0].as_ref().unwrap().quote.as_deref(),
            Some("quoted")
        );
        assert_eq!(candidates[1].as_ref().unwrap().quote, None);
        assert_eq!(candidates[1].as_ref().unwrap().message_id, MessageId(5));
        assert!(candidates[2].is_none());
        assert_eq!(reply_fallback_candidates(None), vec![None]);
    }

    #[test]
    fn album_rebuild_only_accepts_telegram_media_group_combinations() {
        let photo = InputMedia::Photo(InputMediaPhoto::new(InputFile::file_id("photo".into())));
        let video = InputMedia::Video(InputMediaVideo::new(InputFile::file_id("video".into())));
        let audio = InputMedia::Audio(InputMediaAudio::new(InputFile::file_id("audio".into())));
        let document =
            InputMedia::Document(InputMediaDocument::new(InputFile::file_id("doc".into())));
        let animation =
            InputMedia::Animation(InputMediaAnimation::new(InputFile::file_id("gif".into())));
        assert!(compatible_media_group(&[photo.clone(), video.clone()]));
        assert!(compatible_media_group(&[audio.clone(), audio.clone()]));
        assert!(compatible_media_group(&[
            document.clone(),
            document.clone()
        ]));
        assert!(!compatible_media_group(&[photo.clone(), audio]));
        assert!(!compatible_media_group(&[photo.clone(), animation]));
        assert!(!compatible_media_group(&[photo]));
    }
}
