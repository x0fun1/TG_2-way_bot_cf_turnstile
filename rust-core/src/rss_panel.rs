use crate::{bot::State, rss::RssService};
use anyhow::Result;
use serde_json::Value;
use std::{
    collections::{HashMap, VecDeque},
    time::{Duration, Instant},
};
use teloxide::{
    prelude::*,
    types::{InlineKeyboardButton, InlineKeyboardMarkup, LinkPreviewOptions},
};

const FEEDS_PER_PAGE: usize = 5;
const KEYWORDS_PER_PAGE: usize = 10;
const REFERENCE_LIMIT: usize = 512;
const REFERENCE_LIFETIME: Duration = Duration::from_secs(15 * 60);

#[derive(Clone)]
struct FeedRef {
    owner: String,
    url: String,
    list_page: usize,
}

#[derive(Clone)]
enum Action {
    Detail(FeedRef, usize),
    Remove(FeedRef, Option<String>, usize),
}

#[derive(Default)]
pub(crate) struct References {
    order: VecDeque<(Instant, u128)>,
    actions: HashMap<u128, (i64, Action)>,
}

impl References {
    fn prune(&mut self, now: Instant) {
        while self.order.front().is_some_and(|(created, _)| {
            now.duration_since(*created) >= REFERENCE_LIFETIME || self.order.len() > REFERENCE_LIMIT
        }) {
            if let Some((_, token)) = self.order.pop_front() {
                self.actions.remove(&token);
            }
        }
    }

    fn link(&mut self, admin: i64, action: Action, now: Instant) -> String {
        let token = loop {
            let token = rand::random::<u128>();
            if let std::collections::hash_map::Entry::Vacant(entry) = self.actions.entry(token) {
                entry.insert((admin, action));
                break token;
            }
        };
        self.order.push_back((now, token));
        self.prune(now);
        format!("panel:rss:go:{token:032x}")
    }

    fn resolve(&mut self, admin: i64, token: &str, now: Instant) -> Option<(u128, Action)> {
        self.prune(now);
        let token = u128::from_str_radix(token, 16).ok()?;
        self.actions
            .get(&token)
            .filter(|(owner, _)| *owner == admin)
            .map(|(_, action)| (token, action.clone()))
    }
}

type View = (String, Vec<Vec<InlineKeyboardButton>>);

fn console(rss: &RssService) -> View {
    let (status, toggle, data) = if rss.enabled() {
        ("开启", "关闭 RSS", "panel:rss:off")
    } else {
        ("关闭", "开启 RSS", "panel:rss:on")
    };
    (
        format!(
            "RSS 订阅控制台\n\n当前状态：{status}\n检查间隔：{} 秒\n\n私聊命令：/rss_add、/rss_list、/rss_remove；管理员可用 /rss_interval 秒数。",
            rss.interval()
        ),
        vec![
            vec![InlineKeyboardButton::callback(toggle, data)],
            vec![InlineKeyboardButton::callback(
                "查看全部订阅",
                "panel:rss:list:1",
            )],
            vec![InlineKeyboardButton::callback("返回管理面板", "panel:menu")],
        ],
    )
}

fn clipped(value: &str, limit: usize) -> String {
    let mut chars = value.chars();
    let mut result: String = chars.by_ref().take(limit).collect();
    if chars.next().is_some() {
        result.push('…');
    }
    result
}

fn title<'a>(feed: &'a Value, url: &'a str) -> &'a str {
    feed.get("title").and_then(Value::as_str).unwrap_or(url)
}

fn keyword_iter(feed: &Value) -> impl Iterator<Item = &str> {
    feed.get("keywords")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
}

fn listing(rss: &RssService, refs: &mut References, admin: i64, page: usize, now: Instant) -> View {
    let mut feeds: Vec<_> = rss
        .subscriptions
        .as_object()
        .into_iter()
        .flatten()
        .flat_map(|(owner, user)| {
            user.get("rss_feeds")
                .and_then(Value::as_object)
                .into_iter()
                .flatten()
                .map(move |(url, feed)| (owner, url, feed))
        })
        .collect();
    feeds.sort_unstable_by_key(|&(owner, url, feed)| (owner, title(feed, url), url));
    let total = feeds.len();
    let pages = total.div_ceil(FEEDS_PER_PAGE).max(1);
    let page = page.clamp(1, pages);
    let start = (page - 1) * FEEDS_PER_PAGE;
    let mut text = if total == 0 {
        "当前没有任何 RSS 订阅。".to_owned()
    } else {
        format!("RSS 订阅列表（第 {page}/{pages} 页，共 {total} 条）")
    };
    let mut rows = Vec::new();
    for (index, (owner, url, feed)) in feeds
        .into_iter()
        .enumerate()
        .skip(start)
        .take(FEEDS_PER_PAGE)
    {
        let number = index + 1;
        text.push_str(&format!(
            "\n\n{number}. {}\n用户：{}\n链接：{}\n关键词：{} 个",
            clipped(title(feed, url), 80),
            clipped(owner, 30),
            clipped(url, 180),
            keyword_iter(feed).count(),
        ));
        let target = FeedRef {
            owner: owner.clone(),
            url: url.clone(),
            list_page: page,
        };
        rows.push(vec![InlineKeyboardButton::callback(
            format!("管理 #{number}"),
            refs.link(admin, Action::Detail(target, 1), now),
        )]);
    }
    let mut nav = Vec::new();
    if page > 1 {
        nav.push(InlineKeyboardButton::callback(
            "上一页",
            format!("panel:rss:list:{}", page - 1),
        ));
    }
    if page < pages {
        nav.push(InlineKeyboardButton::callback(
            "下一页",
            format!("panel:rss:list:{}", page + 1),
        ));
    }
    if !nav.is_empty() {
        rows.push(nav);
    }
    rows.push(vec![InlineKeyboardButton::callback(
        "返回 RSS 控制台",
        "panel:rss",
    )]);
    (text, rows)
}

fn detail(
    rss: &RssService,
    refs: &mut References,
    admin: i64,
    target: &FeedRef,
    page: usize,
    now: Instant,
) -> Option<View> {
    let feed = rss
        .subscriptions
        .get(&target.owner)?
        .get("rss_feeds")?
        .get(&target.url)?;
    let count = keyword_iter(feed).count();
    let pages = count.div_ceil(KEYWORDS_PER_PAGE).max(1);
    let page = page.clamp(1, pages);
    let mut text = format!(
        "RSS 订阅详情\n\n用户：{}\n标题：{}\n链接：{}",
        clipped(&target.owner, 30),
        clipped(title(feed, &target.url), 160),
        clipped(&target.url, 900)
    );
    let mut rows = vec![vec![InlineKeyboardButton::callback(
        "移除该订阅",
        refs.link(admin, Action::Remove(target.clone(), None, page), now),
    )]];
    if count == 0 {
        text.push_str("\n\n关键词：无（推送所有更新）");
    } else {
        text.push_str(&format!(
            "\n\n关键词（第 {page}/{pages} 页，共 {count} 个）："
        ));
        for keyword in keyword_iter(feed)
            .skip((page - 1) * KEYWORDS_PER_PAGE)
            .take(KEYWORDS_PER_PAGE)
        {
            let label = clipped(keyword, 80);
            text.push_str(&format!("\n- {label}"));
            rows.push(vec![InlineKeyboardButton::callback(
                format!("删除：{}", clipped(keyword, 32)),
                refs.link(
                    admin,
                    Action::Remove(target.clone(), Some(keyword.to_owned()), page),
                    now,
                ),
            )]);
        }
    }
    let mut nav = Vec::new();
    if page > 1 {
        nav.push(InlineKeyboardButton::callback(
            "上一页",
            refs.link(admin, Action::Detail(target.clone(), page - 1), now),
        ));
    }
    if page < pages {
        nav.push(InlineKeyboardButton::callback(
            "下一页",
            refs.link(admin, Action::Detail(target.clone(), page + 1), now),
        ));
    }
    if !nav.is_empty() {
        rows.push(nav);
    }
    rows.push(vec![InlineKeyboardButton::callback(
        "返回订阅列表",
        format!("panel:rss:list:{}", target.list_page),
    )]);
    Some((text, rows))
}

// Caller checks the admin allowlist before routing here.
pub(crate) async fn callback(
    bot: &Bot,
    q: &CallbackQuery,
    state: &State,
    admin: i64,
    action: &str,
) -> Result<()> {
    let now = Instant::now();
    let result = {
        let mut rss = state.rss.lock().await;
        let mut refs = state.rss_panel.lock().expect("RSS reference lock");
        let mut notice = None;
        let view = match action {
            "" => Some(console(&rss)),
            ":on" | ":off" => {
                let enabled = action == ":on";
                rss.set_enabled(enabled)?;
                notice = Some(if enabled {
                    "RSS 已开启。"
                } else {
                    "RSS 已关闭。"
                });
                Some(console(&rss))
            }
            _ if action.starts_with(":list:") => Some(listing(
                &rss,
                &mut refs,
                admin,
                action[6..].parse().unwrap_or(1),
                now,
            )),
            _ => match action
                .strip_prefix(":go:")
                .and_then(|token| refs.resolve(admin, token, now))
            {
                Some((_, Action::Detail(target, page))) => Some(
                    detail(&rss, &mut refs, admin, &target, page, now).unwrap_or_else(|| {
                        notice = Some("该订阅已不存在。");
                        listing(&rss, &mut refs, admin, target.list_page, now)
                    }),
                ),
                Some((token, Action::Remove(target, keyword, page))) => {
                    let changed =
                        rss.remove_subscription(&target.owner, &target.url, keyword.as_deref())?;
                    refs.actions.remove(&token);
                    notice = Some(match (changed, keyword.is_some()) {
                        (true, true) => "关键词已移除。",
                        (true, false) => "订阅已移除。",
                        (false, _) => "该条目已不存在。",
                    });
                    Some(
                        detail(&rss, &mut refs, admin, &target, page, now).unwrap_or_else(|| {
                            listing(&rss, &mut refs, admin, target.list_page, now)
                        }),
                    )
                }
                None => {
                    notice = Some("此按钮已失效，请重新打开订阅列表。");
                    None
                }
            },
        };
        (view, notice)
    };
    let (view, notice) = result;
    let mut answer = bot.answer_callback_query(q.id.clone());
    if let Some(notice) = notice {
        answer = answer.text(notice).show_alert(view.is_none());
    }
    answer.await?;
    let Some((text, rows)) = view else {
        return Ok(());
    };
    let markup = InlineKeyboardMarkup::new(rows);
    let preview = LinkPreviewOptions {
        is_disabled: true,
        url: None,
        prefer_small_media: false,
        prefer_large_media: false,
        show_above_text: false,
    };
    if let Some(message) = q.regular_message() {
        let result = bot
            .edit_message_text(message.chat.id, message.id, text)
            .link_preview_options(preview)
            .reply_markup(markup)
            .await;
        if let Err(error) = result
            && !matches!(
                error,
                teloxide::RequestError::Api(teloxide::ApiError::MessageNotModified)
            )
        {
            return Err(error.into());
        }
    } else {
        let chat = q
            .message
            .as_ref()
            .map_or(ChatId(admin), |message| message.chat().id);
        bot.send_message(chat, text)
            .link_preview_options(preview)
            .reply_markup(markup)
            .await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn panel_tokens_are_bounded_admin_scoped_and_expire() {
        let mut refs = References::default();
        let now = Instant::now();
        let action = Action::Detail(
            FeedRef {
                owner: "42".into(),
                url: "https://example.com/very/long/feed".repeat(10),
                list_page: 1,
            },
            1,
        );
        let first = refs.link(1, action.clone(), now);
        assert!(first.len() <= 64);
        let token = first.strip_prefix("panel:rss:go:").unwrap();
        assert!(refs.resolve(2, token, now).is_none());
        assert!(refs.resolve(1, token, now).is_some());
        for _ in 0..REFERENCE_LIMIT {
            refs.link(1, action.clone(), now);
        }
        assert_eq!(refs.actions.len(), REFERENCE_LIMIT);
        assert!(refs.resolve(1, token, now).is_none());
        let last = refs.link(1, action, now);
        assert!(
            refs.resolve(1, &last[13..], now + REFERENCE_LIFETIME)
                .is_none()
        );
        assert!(refs.actions.is_empty());
    }
}
