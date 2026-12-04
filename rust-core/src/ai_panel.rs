use crate::{ai_autoreply, bot::State, database};
use anyhow::Result;
use std::time::{Duration, Instant};
use teloxide::{
    ApiError, RequestError,
    prelude::*,
    types::{InlineKeyboardButton, InlineKeyboardMarkup},
};

const PAGE_SIZE: usize = 5;
const CATALOG_LIFETIME: Duration = Duration::from_secs(15 * 60);

pub(crate) struct Catalog {
    token: u64,
    chat: ChatId,
    created: Instant,
    provider: &'static str,
    models: Vec<String>,
}

type View = (String, InlineKeyboardMarkup);

async fn menu(state: &State) -> Result<View> {
    let provider = database::setting(&state.db, "ai_provider")
        .await?
        .unwrap_or_else(|| "gemini".into());
    let gemini = database::model_name(&state.db, "gemini").await?;
    let openai = database::model_name(&state.db, "openai").await?;
    Ok((
        format!("AI 模型设置\n\n当前提供商：{provider}\nGemini：{gemini}\nOpenAI：{openai}"),
        InlineKeyboardMarkup::new(vec![
            vec![
                InlineKeyboardButton::callback("使用 Gemini", "panel:ai:use:gemini"),
                InlineKeyboardButton::callback("使用 OpenAI", "panel:ai:use:openai"),
            ],
            vec![
                InlineKeyboardButton::callback("Gemini 模型列表", "panel:ai:load:gemini"),
                InlineKeyboardButton::callback("OpenAI 模型列表", "panel:ai:load:openai"),
            ],
            vec![InlineKeyboardButton::callback("返回管理面板", "panel:menu")],
        ]),
    ))
}

fn models_page(catalog: &Catalog, page: usize) -> View {
    let pages = catalog.models.len().div_ceil(PAGE_SIZE).max(1);
    let page = page.clamp(1, pages);
    let offset = (page - 1) * PAGE_SIZE;
    let token = catalog.token;
    let mut rows: Vec<_> = catalog
        .models
        .iter()
        .enumerate()
        .skip(offset)
        .take(PAGE_SIZE)
        .map(|(index, name)| {
            vec![InlineKeyboardButton::callback(
                name.chars().take(60).collect::<String>(),
                format!("panel:ai:pick:{token:016x}:{index}"),
            )]
        })
        .collect();
    let navigation: Vec<_> = [
        (page > 1, "上一页", page - 1),
        (page < pages, "下一页", page + 1),
    ]
    .into_iter()
    .filter(|(visible, _, _)| *visible)
    .map(|(_, label, target)| {
        InlineKeyboardButton::callback(label, format!("panel:ai:page:{token:016x}:{target}"))
    })
    .collect();
    if !navigation.is_empty() {
        rows.push(navigation);
    }
    rows.push(vec![InlineKeyboardButton::callback(
        "返回 AI 模型设置",
        "panel:ai",
    )]);
    let title = if catalog.models.is_empty() {
        format!("{} API 未返回可选模型。", catalog.provider)
    } else {
        format!("{} 模型列表（第 {page}/{pages} 页）", catalog.provider)
    };
    (title, InlineKeyboardMarkup::new(rows))
}

pub(crate) async fn callback(
    bot: &Bot,
    query: &CallbackQuery,
    state: &State,
    admin: i64,
    action: &str,
) -> Result<()> {
    let Some(message) = query.message.as_ref() else {
        bot.answer_callback_query(query.id.clone()).await?;
        return Ok(());
    };
    let chat = message.chat().id;
    bot.answer_callback_query(query.id.clone()).await?;
    let view = match action {
        "" => menu(state).await?,
        ":use:gemini" | ":use:openai" => {
            let provider = action.trim_start_matches(":use:");
            database::set_setting(&state.db, "ai_provider", provider, "自动回复提供商").await?;
            menu(state).await?
        }
        ":load:gemini" | ":load:openai" => {
            let provider = if action == ":load:gemini" {
                "gemini"
            } else {
                "openai"
            };
            match ai_autoreply::list_models(&state.config, provider).await {
                Ok(models) => {
                    let catalog = Catalog {
                        token: rand::random(),
                        chat,
                        created: Instant::now(),
                        provider,
                        models,
                    };
                    let view = models_page(&catalog, 1);
                    let mut catalogs = state.ai_catalogs.lock().expect("AI model catalog lock");
                    catalogs.retain(|_, previous| previous.created.elapsed() < CATALOG_LIFETIME);
                    catalogs.insert(admin, catalog);
                    view
                }
                Err(error) => (
                    format!("获取 {provider} 模型列表失败。{error}"),
                    InlineKeyboardMarkup::new([[InlineKeyboardButton::callback(
                        "返回 AI 模型设置",
                        "panel:ai",
                    )]]),
                ),
            }
        }
        _ => {
            let Some((kind, token, index)) = parse_selection(action) else {
                return Ok(());
            };
            let (view, selection) = {
                let catalogs = state.ai_catalogs.lock().expect("AI model catalog lock");
                let catalog = catalogs.get(&admin).filter(|catalog| {
                    catalog.chat == chat
                        && catalog.token == token
                        && catalog.created.elapsed() < CATALOG_LIFETIME
                });
                match (kind, catalog) {
                    ("page", Some(catalog)) => (Some(models_page(catalog, index)), None),
                    ("pick", Some(catalog)) => (
                        None,
                        catalog
                            .models
                            .get(index)
                            .map(|model| (catalog.provider, model.clone())),
                    ),
                    _ => (None, None),
                }
            };
            if let Some(view) = view {
                view
            } else if let Some((provider, model)) = selection {
                database::set_setting(
                    &state.db,
                    &format!("{provider}_model_autoreply"),
                    &model,
                    "自动回复模型",
                )
                .await?;
                menu(state).await?
            } else {
                (
                    "模型列表已过期，请重新打开。".into(),
                    InlineKeyboardMarkup::new([[InlineKeyboardButton::callback(
                        "返回 AI 模型设置",
                        "panel:ai",
                    )]]),
                )
            }
        }
    };
    let (text, keyboard) = view;
    match bot
        .edit_message_text(chat, message.id(), &text)
        .reply_markup(keyboard.clone())
        .await
    {
        Ok(_) | Err(RequestError::Api(ApiError::MessageNotModified)) => {}
        Err(_) => {
            bot.send_message(chat, text).reply_markup(keyboard).await?;
        }
    }
    Ok(())
}

fn parse_selection(action: &str) -> Option<(&str, u64, usize)> {
    let (kind, rest) = action.strip_prefix(':')?.split_once(':')?;
    let (token, index) = rest.split_once(':')?;
    Some((
        kind,
        u64::from_str_radix(token, 16).ok()?,
        index.parse().ok()?,
    ))
}
