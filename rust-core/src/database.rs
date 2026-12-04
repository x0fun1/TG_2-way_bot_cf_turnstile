use anyhow::Result;
use sqlx::{
    Row, SqlitePool,
    sqlite::{SqliteConnectOptions, SqlitePoolOptions},
};
use std::path::Path;

#[derive(Debug, Clone)]
pub struct User {
    pub user_id: i64,
    pub first_name: String,
    pub username: Option<String>,
    pub last_name: Option<String>,
    pub is_verified: bool,
    pub thread_id: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Mapping {
    pub user_id: i64,
    pub user_chat_id: i64,
    pub user_message_id: i32,
    pub admin_chat_id: i64,
    pub admin_message_id: i32,
    pub thread_id: i64,
    pub origin_side: String,
}

pub async fn connect(path: &str) -> Result<SqlitePool> {
    if let Some(parent) = Path::new(path)
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
    {
        tokio::fs::create_dir_all(parent).await?;
    }
    let options = SqliteConnectOptions::new()
        .filename(path)
        .create_if_missing(true)
        .foreign_keys(true)
        .busy_timeout(std::time::Duration::from_secs(5));
    let pool = SqlitePoolOptions::new()
        .max_connections(5)
        .connect_with(options)
        .await?;
    initialize(&pool).await?;
    Ok(pool)
}

async fn initialize(db: &SqlitePool) -> Result<()> {
    // The existing SQLite data directory can be mounted directly when upgrading.
    let schema = [
        "CREATE TABLE IF NOT EXISTS users (user_id INTEGER PRIMARY KEY, username TEXT, first_name TEXT NOT NULL, last_name TEXT, language_code TEXT, is_verified INTEGER DEFAULT 0, is_blacklisted INTEGER DEFAULT 0, blacklist_strikes INTEGER DEFAULT 0 NOT NULL, thread_id INTEGER, created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, last_active TIMESTAMP DEFAULT CURRENT_TIMESTAMP, message_count INTEGER DEFAULT 0)",
        "CREATE INDEX IF NOT EXISTS idx_users_username ON users(username)",
        "CREATE INDEX IF NOT EXISTS idx_users_verified ON users(is_verified)",
        "CREATE INDEX IF NOT EXISTS idx_users_blacklisted ON users(is_blacklisted)",
        "CREATE INDEX IF NOT EXISTS idx_users_thread ON users(thread_id)",
        "CREATE TABLE IF NOT EXISTS messages (id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER NOT NULL, message_id INTEGER NOT NULL, thread_id INTEGER, content TEXT, media_type TEXT, media_file_id TEXT, direction TEXT NOT NULL, is_forwarded INTEGER DEFAULT 0, reply_to_message_id INTEGER, created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, FOREIGN KEY (user_id) REFERENCES users(user_id) ON DELETE CASCADE)",
        "CREATE INDEX IF NOT EXISTS idx_messages_user ON messages(user_id)",
        "CREATE INDEX IF NOT EXISTS idx_messages_thread ON messages(thread_id)",
        "CREATE INDEX IF NOT EXISTS idx_messages_direction ON messages(direction)",
        "CREATE INDEX IF NOT EXISTS idx_messages_created ON messages(created_at)",
        "CREATE TABLE IF NOT EXISTS message_mappings (id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER NOT NULL, user_chat_id INTEGER NOT NULL, user_message_id INTEGER NOT NULL, admin_chat_id INTEGER NOT NULL, admin_message_id INTEGER NOT NULL, thread_id INTEGER NOT NULL, origin_side TEXT NOT NULL CHECK (origin_side IN ('user', 'admin')), created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, UNIQUE (user_chat_id, user_message_id), UNIQUE (admin_chat_id, admin_message_id), FOREIGN KEY (user_id) REFERENCES users(user_id) ON DELETE CASCADE)",
        "CREATE INDEX IF NOT EXISTS idx_message_mappings_user ON message_mappings(user_id)",
        "CREATE INDEX IF NOT EXISTS idx_message_mappings_thread ON message_mappings(thread_id)",
        "CREATE TABLE IF NOT EXISTS blacklist (user_id INTEGER PRIMARY KEY, reason TEXT NOT NULL, blocked_by INTEGER NOT NULL, blocked_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, permanent INTEGER DEFAULT 0, FOREIGN KEY (user_id) REFERENCES users(user_id) ON DELETE CASCADE)",
        "CREATE INDEX IF NOT EXISTS idx_blacklist_blocked_at ON blacklist(blocked_at)",
        "CREATE TABLE IF NOT EXISTS admins (user_id INTEGER PRIMARY KEY, username TEXT, first_name TEXT, added_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, added_by INTEGER, is_active INTEGER DEFAULT 1, permissions TEXT DEFAULT 'all')",
        "CREATE INDEX IF NOT EXISTS idx_admins_active ON admins(is_active)",
        "CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL, description TEXT, updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)",
        "CREATE TABLE IF NOT EXISTS statistics (id INTEGER PRIMARY KEY AUTOINCREMENT, stat_date DATE NOT NULL, total_users INTEGER DEFAULT 0, active_users INTEGER DEFAULT 0, messages_sent INTEGER DEFAULT 0, messages_received INTEGER DEFAULT 0, verifications_passed INTEGER DEFAULT 0, verifications_failed INTEGER DEFAULT 0, users_blocked INTEGER DEFAULT 0, users_unblocked INTEGER DEFAULT 0, created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, UNIQUE(stat_date))",
        "CREATE INDEX IF NOT EXISTS idx_statistics_date ON statistics(stat_date)",
        "CREATE TABLE IF NOT EXISTS filtered_messages (id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER NOT NULL, message_id INTEGER NOT NULL, content TEXT, reason TEXT, media_type TEXT, media_file_id TEXT, filtered_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, FOREIGN KEY (user_id) REFERENCES users(user_id) ON DELETE CASCADE)",
        "CREATE INDEX IF NOT EXISTS idx_filtered_messages_user_id ON filtered_messages(user_id)",
        "CREATE TABLE IF NOT EXISTS knowledge_base (id INTEGER PRIMARY KEY AUTOINCREMENT, title TEXT NOT NULL, content TEXT NOT NULL, created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)",
        "CREATE INDEX IF NOT EXISTS idx_knowledge_base_title ON knowledge_base(title)",
        "CREATE TABLE IF NOT EXISTS exemptions (user_id INTEGER PRIMARY KEY, is_permanent INTEGER DEFAULT 0, expires_at TIMESTAMP, exempted_by INTEGER NOT NULL, reason TEXT, created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, FOREIGN KEY (user_id) REFERENCES users(user_id) ON DELETE CASCADE)",
        "CREATE INDEX IF NOT EXISTS idx_exemptions_expires ON exemptions(expires_at)",
        "CREATE INDEX IF NOT EXISTS idx_exemptions_permanent ON exemptions(is_permanent)",
    ];
    for statement in schema {
        sqlx::query(statement).execute(db).await?;
    }
    sqlx::raw_sql(include_str!("turnstile/schema.sql"))
        .execute(db)
        .await?;
    // Idempotent legacy migrations: only add columns missing from old installs.
    let users = sqlx::query("PRAGMA table_info(users)")
        .fetch_all(db)
        .await?;
    if !users.iter().any(|row| {
        row.try_get::<String, _>("name")
            .is_ok_and(|n| n == "blacklist_strikes")
    }) {
        sqlx::query("ALTER TABLE users ADD COLUMN blacklist_strikes INTEGER DEFAULT 0 NOT NULL")
            .execute(db)
            .await?;
    }
    let blacklist = sqlx::query("PRAGMA table_info(blacklist)")
        .fetch_all(db)
        .await?;
    if !blacklist.iter().any(|row| {
        row.try_get::<String, _>("name")
            .is_ok_and(|n| n == "permanent")
    }) {
        sqlx::query("ALTER TABLE blacklist ADD COLUMN permanent INTEGER DEFAULT 0")
            .execute(db)
            .await?;
    }
    for (key, value, description) in [
        ("bot_version", "1.0.0", "机器人当前版本"),
        (
            "welcome_message",
            "欢迎使用本机器人！",
            "新用户收到的欢迎消息",
        ),
        (
            "verification_enabled",
            "1",
            "是否启用新用户验证 (1=是, 0=否)",
        ),
        ("max_message_length", "4096", "允许接收的最大消息长度"),
        ("queue_max_size", "1000", "内部消息处理队列的最大容量"),
        (
            "autoreply_enabled",
            "0",
            "是否启用自动回复功能 (1=是, 0=否)",
        ),
        (
            "ai_provider",
            "gemini",
            "当前使用的AI提供商 (gemini, openai)",
        ),
        (
            "gemini_model_autoreply",
            "gemini-2.5-flash",
            "Gemini 自动回复模型",
        ),
        ("openai_model_autoreply", "gpt-4.1", "OpenAI 自动回复模型"),
    ] {
        sqlx::query("INSERT OR IGNORE INTO settings (key,value,description) VALUES (?,?,?)")
            .bind(key)
            .bind(value)
            .bind(description)
            .execute(db)
            .await?;
    }
    sqlx::query("DELETE FROM settings WHERE key IN ('openai_model','gemini_model')")
        .execute(db)
        .await?;
    Ok(())
}

pub async fn upsert_user(
    db: &SqlitePool,
    user_id: i64,
    username: Option<&str>,
    first_name: &str,
    last_name: Option<&str>,
    language: Option<&str>,
) -> Result<User> {
    sqlx::query("INSERT INTO users (user_id,username,first_name,last_name,language_code,last_active) VALUES (?,?,?,?,?,CURRENT_TIMESTAMP) ON CONFLICT(user_id) DO UPDATE SET username=excluded.username,first_name=excluded.first_name,last_name=excluded.last_name,language_code=excluded.language_code,last_active=CURRENT_TIMESTAMP")
        .bind(user_id).bind(username).bind(first_name).bind(last_name).bind(language).execute(db).await?;
    get_user(db, user_id)
        .await?
        .ok_or_else(|| anyhow::anyhow!("user disappeared after upsert"))
}
pub async fn get_user(db: &SqlitePool, id: i64) -> Result<Option<User>> {
    Ok(sqlx::query(
        "SELECT user_id,first_name,username,last_name,is_verified,thread_id FROM users WHERE user_id=?",
    )
    .bind(id)
    .fetch_optional(db)
    .await?
    .map(|r| User {
        user_id: r.get(0),
        first_name: r.get(1),
        username: r.get(2),
        last_name:r.get(3),
        is_verified: r.get::<i64, _>(4) != 0,
        thread_id: r.get(5),
    }))
}
pub async fn set_verified(db: &SqlitePool, id: i64, value: bool) -> Result<()> {
    sqlx::query("UPDATE users SET is_verified=? WHERE user_id=?")
        .bind(value as i64)
        .bind(id)
        .execute(db)
        .await?;
    Ok(())
}
pub(crate) async fn assign_thread(db: &SqlitePool, id: i64, thread: i64) -> Result<bool> {
    let updated = sqlx::query("UPDATE users SET thread_id=? WHERE user_id=? AND thread_id IS NULL")
        .bind(thread)
        .bind(id)
        .execute(db)
        .await?;
    Ok(updated.rows_affected() == 1)
}

pub(crate) async fn reset_deleted_topic(db: &SqlitePool, id: i64, thread: i64) -> Result<bool> {
    let mut tx = db.begin().await?;
    let updated = sqlx::query(
        "UPDATE users SET thread_id=NULL,is_verified=0 WHERE user_id=? AND thread_id=?",
    )
    .bind(id)
    .bind(thread)
    .execute(&mut *tx)
    .await?;
    if updated.rows_affected() == 0 {
        return Ok(false);
    }
    sqlx::query("DELETE FROM turnstile_sessions WHERE user_id=?")
        .bind(id)
        .execute(&mut *tx)
        .await?;
    sqlx::query("DELETE FROM message_mappings WHERE user_id=? AND thread_id=?")
        .bind(id)
        .bind(thread)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(true)
}

pub async fn blacklist(
    db: &SqlitePool,
    id: i64,
    reason: &str,
    by: i64,
    permanent: bool,
) -> Result<()> {
    apply_blacklist(db, id, reason, by, permanent, true).await?;
    Ok(())
}

pub(crate) async fn set_card_blacklist(
    db: &SqlitePool,
    id: i64,
    by: i64,
    blocked: bool,
) -> Result<bool> {
    if blocked {
        apply_blacklist(db, id, "用户信息卡片快捷封禁", by, true, false).await
    } else {
        remove_blacklist(db, id, true).await
    }
}

async fn apply_blacklist(
    db: &SqlitePool,
    id: i64,
    reason: &str,
    by: i64,
    permanent: bool,
    replace: bool,
) -> Result<bool> {
    let mut tx = db.begin().await?;
    sqlx::query("INSERT OR IGNORE INTO users (user_id,first_name) VALUES (?,?)")
        .bind(id)
        .bind(format!("User_{id}"))
        .execute(&mut *tx)
        .await?;
    let inserted = sqlx::query(
        "INSERT OR REPLACE INTO blacklist (user_id,reason,blocked_by,permanent)
         SELECT ?,?,?,? WHERE ? OR NOT EXISTS (SELECT 1 FROM blacklist WHERE user_id=?)",
    )
    .bind(id)
    .bind(reason)
    .bind(by)
    .bind(permanent as i64)
    .bind(replace)
    .bind(id)
    .execute(&mut *tx)
    .await?;
    if inserted.rows_affected() == 0 {
        return Ok(false);
    }
    sqlx::query(
        "UPDATE users SET is_blacklisted=1,blacklist_strikes=blacklist_strikes+1 WHERE user_id=?",
    )
    .bind(id)
    .execute(&mut *tx)
    .await?;
    // Invalidate any link issued before this admin action.
    sqlx::query("DELETE FROM turnstile_sessions WHERE user_id=?")
        .bind(id)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(true)
}
pub async fn rate_limit_ban(db: &SqlitePool, id: i64, bot_id: i64) -> Result<()> {
    let mut tx = db.begin().await?;
    sqlx::query("INSERT OR IGNORE INTO users (user_id,first_name) VALUES (?,?)")
        .bind(id)
        .bind(format!("User_{id}"))
        .execute(&mut *tx)
        .await?;
    sqlx::query("UPDATE users SET is_blacklisted=1,blacklist_strikes=99 WHERE user_id=?")
        .bind(id)
        .execute(&mut *tx)
        .await?;
    sqlx::query(
        "INSERT OR REPLACE INTO blacklist (user_id,reason,blocked_by,permanent) VALUES (?,?,?,1)",
    )
    .bind(id)
    .bind("忽略速率限制警告，多次超出限制")
    .bind(bot_id)
    .execute(&mut *tx)
    .await?;
    sqlx::query("DELETE FROM turnstile_sessions WHERE user_id=?")
        .bind(id)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(())
}
pub async fn blacklist_status(db: &SqlitePool, id: i64) -> Result<Option<(bool, String)>> {
    Ok(
        sqlx::query("SELECT permanent,reason FROM blacklist WHERE user_id=?")
            .bind(id)
            .fetch_optional(db)
            .await?
            .map(|r| (r.get::<i64, _>(0) != 0, r.get(1))),
    )
}
pub async fn unblacklist(db: &SqlitePool, id: i64) -> Result<()> {
    remove_blacklist(db, id, false).await?;
    Ok(())
}

async fn remove_blacklist(db: &SqlitePool, id: i64, only_if_blocked: bool) -> Result<bool> {
    let mut tx = db.begin().await?;
    let removed = sqlx::query("DELETE FROM blacklist WHERE user_id=?")
        .bind(id)
        .execute(&mut *tx)
        .await?;
    let changed = removed.rows_affected() == 1;
    if only_if_blocked && !changed {
        return Ok(false);
    }
    sqlx::query("UPDATE users SET is_blacklisted=0,blacklist_strikes=0 WHERE user_id=?")
        .bind(id)
        .execute(&mut *tx)
        .await?;
    sqlx::query("DELETE FROM turnstile_sessions WHERE user_id=?")
        .bind(id)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(changed)
}
pub async fn counts(db: &SqlitePool) -> Result<(i64, i64)> {
    let users = sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM users")
        .fetch_one(db)
        .await?;
    let blocked = sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM blacklist")
        .fetch_one(db)
        .await?;
    Ok((users, blocked))
}
pub async fn users_page(
    db: &SqlitePool,
    page: usize,
    per_page: i64,
) -> Result<(Vec<(i64, String, Option<String>, bool, i64)>, i64)> {
    let total = sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM users")
        .fetch_one(db)
        .await?;
    let rows=sqlx::query("SELECT user_id,first_name,username,is_blacklisted,message_count FROM users ORDER BY created_at DESC LIMIT ? OFFSET ?").bind(per_page).bind((page.saturating_sub(1) as i64)*per_page).fetch_all(db).await?;
    Ok((
        rows.iter()
            .map(|r| {
                (
                    r.get(0),
                    r.get(1),
                    r.get(2),
                    r.get::<i64, _>(3) != 0,
                    r.get(4),
                )
            })
            .collect(),
        total,
    ))
}
pub async fn blacklist_page(
    db: &SqlitePool,
    page: usize,
    per_page: i64,
) -> Result<(Vec<(i64, String, Option<String>, String, bool)>, i64)> {
    let total = sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM blacklist")
        .fetch_one(db)
        .await?;
    let rows=sqlx::query("SELECT b.user_id,COALESCE(u.first_name,''),u.username,b.reason,b.permanent FROM blacklist b LEFT JOIN users u ON b.user_id=u.user_id ORDER BY b.blocked_at DESC LIMIT ? OFFSET ?").bind(per_page).bind((page.saturating_sub(1) as i64)*per_page).fetch_all(db).await?;
    Ok((
        rows.iter()
            .map(|r| {
                (
                    r.get(0),
                    r.get(1),
                    r.get(2),
                    r.get(3),
                    r.get::<i64, _>(4) != 0,
                )
            })
            .collect(),
        total,
    ))
}
pub async fn blacklist_entries(db: &SqlitePool) -> Result<Vec<(i64, String, String, bool)>> {
    Ok(sqlx::query("SELECT b.user_id,COALESCE(u.first_name,''),COALESCE(b.reason,''),b.permanent FROM blacklist b LEFT JOIN users u ON b.user_id=u.user_id ORDER BY b.blocked_at DESC LIMIT 30").fetch_all(db).await?.iter().map(|r|(r.get(0),r.get(1),r.get(2),r.get::<i64,_>(3)!=0)).collect())
}
pub(crate) async fn filtered_page(
    db: &SqlitePool,
    requested: usize,
) -> Result<(usize, usize, Vec<String>)> {
    let total: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM filtered_messages")
        .fetch_one(db)
        .await?;
    let pages = (total as usize).div_ceil(5).max(1);
    let page = requested.clamp(1, pages);
    let rows = sqlx::query_as::<_, (i64, String, String, String, String)>(
        "SELECT f.user_id, COALESCE(u.first_name,'未知用户'), f.reason,
                COALESCE(f.content,f.media_type,'无文本'), COALESCE(f.filtered_at,'未知时间')
         FROM filtered_messages f LEFT JOIN users u ON u.user_id=f.user_id
         ORDER BY f.filtered_at DESC,f.id DESC LIMIT 5 OFFSET ?",
    )
    .bind(((page - 1) * 5) as i64)
    .fetch_all(db)
    .await?;
    let messages = rows
        .into_iter()
        .map(|(id, name, reason, content, time)| {
            let reason = reason.chars().take(100).collect::<String>();
            let content = content.chars().take(100).collect::<String>();
            format!("{name}（{id}）\n原因：{reason}\n内容：{content}\n时间：{time}")
        })
        .collect();
    Ok((page, pages, messages))
}

pub async fn setting(db: &SqlitePool, key: &str) -> Result<Option<String>> {
    Ok(sqlx::query_scalar("SELECT value FROM settings WHERE key=?")
        .bind(key)
        .fetch_optional(db)
        .await?)
}
pub async fn set_setting(db: &SqlitePool, key: &str, value: &str, description: &str) -> Result<()> {
    sqlx::query("INSERT INTO settings (key,value,description) VALUES (?,?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value,description=excluded.description,updated_at=CURRENT_TIMESTAMP").bind(key).bind(value).bind(description).execute(db).await?;
    Ok(())
}
pub async fn autoreply_enabled(db: &SqlitePool) -> Result<bool> {
    Ok(setting(db, "autoreply_enabled")
        .await?
        .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true")))
}
pub async fn knowledge_content(db: &SqlitePool) -> Result<String> {
    let rows = sqlx::query("SELECT title,content FROM knowledge_base ORDER BY id")
        .fetch_all(db)
        .await?;
    Ok(rows
        .iter()
        .map(|r| {
            format!(
                "标题：{}\n内容：{}",
                r.get::<String, _>(0),
                r.get::<String, _>(1)
            )
        })
        .collect::<Vec<_>>()
        .join("\n\n"))
}
pub async fn knowledge_list(db: &SqlitePool) -> Result<Vec<(i64, String, String)>> {
    Ok(
        sqlx::query("SELECT id,title,content FROM knowledge_base ORDER BY id DESC")
            .fetch_all(db)
            .await?
            .iter()
            .map(|r| (r.get(0), r.get(1), r.get(2)))
            .collect(),
    )
}
pub async fn knowledge_add(db: &SqlitePool, title: &str, content: &str) -> Result<i64> {
    Ok(
        sqlx::query("INSERT INTO knowledge_base (title,content) VALUES (?,?)")
            .bind(title)
            .bind(content)
            .execute(db)
            .await?
            .last_insert_rowid(),
    )
}
pub async fn knowledge_delete(db: &SqlitePool, id: i64) -> Result<bool> {
    Ok(sqlx::query("DELETE FROM knowledge_base WHERE id=?")
        .bind(id)
        .execute(db)
        .await?
        .rows_affected()
        > 0)
}
pub async fn knowledge_update(
    db: &SqlitePool,
    id: i64,
    title: &str,
    content: &str,
) -> Result<bool> {
    Ok(sqlx::query(
        "UPDATE knowledge_base SET title=?,content=?,updated_at=CURRENT_TIMESTAMP WHERE id=?",
    )
    .bind(title)
    .bind(content)
    .bind(id)
    .execute(db)
    .await?
    .rows_affected()
        > 0)
}
pub async fn model_name(db: &SqlitePool, provider: &str) -> Result<String> {
    let (key, default) = if provider == "openai" {
        ("openai_model_autoreply", "gpt-4.1")
    } else {
        ("gemini_model_autoreply", "gemini-2.5-flash")
    };
    Ok(setting(db, key).await?.unwrap_or_else(|| default.into()))
}
pub async fn save_mappings(db: &SqlitePool, mappings: &[Mapping]) -> Result<()> {
    if mappings.is_empty() {
        return Ok(());
    }
    let mut tx = db.begin().await?;
    for m in mappings {
        anyhow::ensure!(
            matches!(m.origin_side.as_str(), "user" | "admin"),
            "origin_side must be either 'user' or 'admin'"
        );
        sqlx::query(
            "INSERT INTO message_mappings
             (user_id,user_chat_id,user_message_id,admin_chat_id,admin_message_id,thread_id,origin_side)
             SELECT ?,?,?,?,?,?,? WHERE EXISTS (SELECT 1 FROM users WHERE user_id=? AND thread_id=?)
             ON CONFLICT DO NOTHING",
        )
        .bind(m.user_id)
        .bind(m.user_chat_id)
        .bind(m.user_message_id)
        .bind(m.admin_chat_id)
        .bind(m.admin_message_id)
        .bind(m.thread_id)
        .bind(&m.origin_side)
        .bind(m.user_id)
        .bind(m.thread_id)
        .execute(&mut *tx)
        .await?;
    }
    for expected in mappings {
        let user = sqlx::query_as::<_, (i64, i64, i32, i64, i32, i64, String)>(
            "SELECT user_id,user_chat_id,user_message_id,admin_chat_id,admin_message_id,thread_id,origin_side FROM message_mappings WHERE user_chat_id=? AND user_message_id=?",
        )
        .bind(expected.user_chat_id)
        .bind(expected.user_message_id)
        .fetch_optional(&mut *tx)
        .await?
        .map(mapping_from_tuple);
        let admin = sqlx::query_as::<_, (i64, i64, i32, i64, i32, i64, String)>(
            "SELECT user_id,user_chat_id,user_message_id,admin_chat_id,admin_message_id,thread_id,origin_side FROM message_mappings WHERE admin_chat_id=? AND admin_message_id=?",
        )
        .bind(expected.admin_chat_id)
        .bind(expected.admin_message_id)
        .fetch_optional(&mut *tx)
        .await?
        .map(mapping_from_tuple);
        anyhow::ensure!(
            user.as_ref() == Some(expected) && admin.as_ref() == Some(expected),
            "topic assignment changed or message endpoint is associated with a different mapping"
        );
    }
    tx.commit().await?;
    Ok(())
}

pub async fn mappings_persisted(db: &SqlitePool, mappings: &[Mapping]) -> Result<bool> {
    for expected in mappings {
        let user =
            mapping_for_user_message(db, expected.user_chat_id, expected.user_message_id).await?;
        let admin =
            mapping_for_admin_message(db, expected.admin_chat_id, expected.admin_message_id)
                .await?;
        if user.as_ref() != Some(expected) || admin.as_ref() != Some(expected) {
            return Ok(false);
        }
    }
    Ok(true)
}

fn mapping_from_tuple(row: (i64, i64, i32, i64, i32, i64, String)) -> Mapping {
    Mapping {
        user_id: row.0,
        user_chat_id: row.1,
        user_message_id: row.2,
        admin_chat_id: row.3,
        admin_message_id: row.4,
        thread_id: row.5,
        origin_side: row.6,
    }
}
pub async fn mapping_for_user_message(
    db: &SqlitePool,
    chat: i64,
    msg: i32,
) -> Result<Option<Mapping>> {
    mapping(db, "user_chat_id", "user_message_id", chat, msg).await
}
pub async fn mapping_for_admin_message(
    db: &SqlitePool,
    chat: i64,
    msg: i32,
) -> Result<Option<Mapping>> {
    mapping(db, "admin_chat_id", "admin_message_id", chat, msg).await
}
async fn mapping(
    db: &SqlitePool,
    chat_col: &str,
    msg_col: &str,
    chat: i64,
    msg: i32,
) -> Result<Option<Mapping>> {
    let sql = format!(
        "SELECT user_id,user_chat_id,user_message_id,admin_chat_id,admin_message_id,thread_id,origin_side FROM message_mappings WHERE {chat_col}=? AND {msg_col}=?"
    );
    Ok(sqlx::query(&sql)
        .bind(chat)
        .bind(msg)
        .fetch_optional(db)
        .await?
        .map(|r| Mapping {
            user_id: r.get(0),
            user_chat_id: r.get(1),
            user_message_id: r.get(2),
            admin_chat_id: r.get(3),
            admin_message_id: r.get(4),
            thread_id: r.get(5),
            origin_side: r.get(6),
        }))
}
pub async fn user_for_thread(db: &SqlitePool, thread: i64) -> Result<Option<User>> {
    Ok(sqlx::query(
        "SELECT user_id,first_name,username,last_name,is_verified,thread_id FROM users WHERE thread_id=?",
    )
    .bind(thread)
    .fetch_optional(db)
    .await?
    .map(|r| User {
        user_id: r.get(0),
        first_name: r.get(1),
        username: r.get(2),
        last_name:r.get(3),
        is_verified: r.get::<i64, _>(4) != 0,
        thread_id: r.get(5),
    }))
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VerificationPurpose {
    Admission,
    Unblock,
}

pub async fn issue_verification(
    db: &SqlitePool,
    user: i64,
    purpose: VerificationPurpose,
    timeout: i64,
) -> Result<String> {
    let purpose = match purpose {
        VerificationPurpose::Admission => "admission",
        VerificationPurpose::Unblock => "unblock",
    };
    let mut tx = db.begin().await?;
    sqlx::query("DELETE FROM turnstile_sessions WHERE expires_at<=unixepoch()")
        .execute(&mut *tx)
        .await?;
    sqlx::query(
        "INSERT INTO turnstile_sessions (user_id,code,purpose,expires_at) VALUES (?,?,?,unixepoch()+?)
         ON CONFLICT(user_id) DO UPDATE SET code=excluded.code,purpose=excluded.purpose,
             expires_at=excluded.expires_at,passed=0,next_submit_at=0
         WHERE turnstile_sessions.purpose<>excluded.purpose",
    )
    .bind(user)
    .bind(format!("{:032x}", rand::random::<u128>()))
    .bind(purpose)
    .bind(timeout)
    .execute(&mut *tx)
    .await?;
    let code = sqlx::query_scalar("SELECT code FROM turnstile_sessions WHERE user_id=?")
        .bind(user)
        .fetch_one(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(code)
}

pub async fn browser_verification(db: &SqlitePool, code: &str) -> Result<Option<bool>> {
    Ok(sqlx::query_scalar(
        "SELECT passed FROM turnstile_sessions WHERE code=? AND expires_at>unixepoch()",
    )
    .bind(code)
    .fetch_optional(db)
    .await?)
}

pub async fn reserve_verification_submit(db: &SqlitePool, code: &str) -> Result<bool> {
    // Longer than the Siteverify timeout, so only one validation runs per link.
    let updated = sqlx::query(
        "UPDATE turnstile_sessions SET next_submit_at=unixepoch()+10
         WHERE code=? AND expires_at>unixepoch() AND passed=0 AND next_submit_at<=unixepoch()",
    )
    .bind(code)
    .execute(db)
    .await?;
    Ok(updated.rows_affected() == 1)
}

pub async fn mark_browser_verified(db: &SqlitePool, code: &str) -> Result<bool> {
    let updated = sqlx::query(
        "UPDATE turnstile_sessions SET passed=1 WHERE code=? AND expires_at>unixepoch() AND passed=0",
    )
    .bind(code)
    .execute(db)
    .await?;
    Ok(updated.rows_affected() == 1)
}

// Consume the browser result and check the current ban state in the same write transaction.
pub async fn finish_verification(
    db: &SqlitePool,
    user: i64,
    code: &str,
    admission_enabled: bool,
    unblock_enabled: bool,
) -> Result<Option<VerificationPurpose>> {
    let mut tx = db.begin().await?;
    let consumed: Option<String> = sqlx::query_scalar(
        "DELETE FROM turnstile_sessions WHERE user_id=? AND code=? AND passed=1 AND expires_at>unixepoch()
         AND ((purpose='admission' AND ?) OR (purpose='unblock' AND ?)) RETURNING purpose",
    )
    .bind(user)
    .bind(code)
    .bind(admission_enabled)
    .bind(unblock_enabled)
    .fetch_optional(&mut *tx)
    .await?;
    let result = match consumed.as_deref() {
        Some("admission") => {
            let updated = sqlx::query(
                "UPDATE users SET is_verified=1 WHERE user_id=?
                 AND NOT EXISTS (SELECT 1 FROM blacklist WHERE user_id=users.user_id)",
            )
            .bind(user)
            .execute(&mut *tx)
            .await?;
            (updated.rows_affected() == 1).then_some(VerificationPurpose::Admission)
        }
        Some("unblock") => {
            let removed = sqlx::query("DELETE FROM blacklist WHERE user_id=? AND permanent=0")
                .bind(user)
                .execute(&mut *tx)
                .await?;
            if removed.rows_affected() == 1 {
                sqlx::query(
                    "UPDATE users SET is_blacklisted=0,blacklist_strikes=0 WHERE user_id=?",
                )
                .bind(user)
                .execute(&mut *tx)
                .await?;
                Some(VerificationPurpose::Unblock)
            } else {
                None
            }
        }
        _ => None,
    };
    tx.commit().await?;
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn path(label: &str) -> String {
        std::env::temp_dir()
            .join(format!(
                "telegram-rust-{label}-{}.db",
                rand::random::<u64>()
            ))
            .to_string_lossy()
            .into_owned()
    }
    #[tokio::test]
    async fn rate_limit_ban_matches_legacy_permanent_blacklist_state() {
        let file = path("rate-limit-ban");
        let db = connect(&file).await.unwrap();
        upsert_user(&db, 42, None, "Alice", None, None)
            .await
            .unwrap();
        let code = issue_verification(&db, 42, VerificationPurpose::Admission, 300)
            .await
            .unwrap();
        assert!(mark_browser_verified(&db, &code).await.unwrap());

        rate_limit_ban(&db, 42, 99).await.unwrap();

        assert_eq!(
            blacklist_status(&db, 42).await.unwrap(),
            Some((true, "忽略速率限制警告，多次超出限制".into()))
        );
        let (blocked, strikes, blocked_by): (i64, i64, i64) = sqlx::query_as(
            "SELECT is_blacklisted,blacklist_strikes,(SELECT blocked_by FROM blacklist WHERE user_id=42) FROM users WHERE user_id=42",
        )
        .fetch_one(&db)
        .await
        .unwrap();
        assert_eq!((blocked, strikes, blocked_by), (1, 99, 99));
        assert_eq!(browser_verification(&db, &code).await.unwrap(), None);
        db.close().await;
        let _ = std::fs::remove_file(file);
    }
    #[tokio::test]
    async fn preserves_legacy_database_schema_and_data_across_reopen() {
        let file = path("compatible");
        let db = connect(&file).await.unwrap();
        let created = upsert_user(&db, 42, Some("alice"), "Alice", Some("Example"), Some("en"))
            .await
            .unwrap();
        assert!(!created.is_verified);
        assert!(assign_thread(&db, 42, 30).await.unwrap());
        let code = issue_verification(&db, 42, VerificationPurpose::Admission, 300)
            .await
            .unwrap();
        assert_eq!(browser_verification(&db, &code).await.unwrap(), Some(false));
        save_mappings(
            &db,
            &[Mapping {
                user_id: 42,
                user_chat_id: 42,
                user_message_id: 10,
                admin_chat_id: -1001,
                admin_message_id: 20,
                thread_id: 30,
                origin_side: "user".into(),
            }],
        )
        .await
        .unwrap();
        db.close().await;
        let db = connect(&file).await.unwrap();
        let user = get_user(&db, 42).await.unwrap().unwrap();
        assert_eq!(user.username.as_deref(), Some("alice"));
        assert_eq!(
            mapping_for_user_message(&db, 42, 10)
                .await
                .unwrap()
                .unwrap()
                .admin_message_id,
            20
        );
        assert_eq!(counts(&db).await.unwrap().0, 1);
        db.close().await;
        let _ = std::fs::remove_file(file);
    }

    #[tokio::test]
    async fn message_mapping_upsert_is_idempotent_but_never_reassigns_endpoints() {
        let file = path("mapping-conflict");
        let db = connect(&file).await.unwrap();
        upsert_user(&db, 41, None, "Alice", None, None)
            .await
            .unwrap();
        upsert_user(&db, 42, None, "Bob", None, None).await.unwrap();
        let original = Mapping {
            user_id: 41,
            user_chat_id: 41,
            user_message_id: 101,
            admin_chat_id: -100,
            admin_message_id: 201,
            thread_id: 301,
            origin_side: "user".into(),
        };
        assert!(
            assign_thread(&db, original.user_id, original.thread_id)
                .await
                .unwrap()
        );
        assert!(assign_thread(&db, 42, 302).await.unwrap());
        save_mappings(&db, std::slice::from_ref(&original))
            .await
            .unwrap();
        save_mappings(&db, std::slice::from_ref(&original))
            .await
            .unwrap();
        assert!(
            mappings_persisted(&db, std::slice::from_ref(&original))
                .await
                .unwrap()
        );

        let changed = Mapping {
            user_id: 42,
            admin_message_id: 202,
            thread_id: 302,
            ..original.clone()
        };
        assert!(
            save_mappings(&db, std::slice::from_ref(&changed))
                .await
                .is_err()
        );
        assert_eq!(
            mapping_for_user_message(&db, 41, 101).await.unwrap(),
            Some(original)
        );
        assert!(
            mapping_for_admin_message(&db, -100, 202)
                .await
                .unwrap()
                .is_none()
        );

        let invalid = Mapping {
            origin_side: "unknown".into(),
            ..changed
        };
        assert!(save_mappings(&db, &[invalid]).await.is_err());
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM message_mappings")
                .fetch_one(&db)
                .await
                .unwrap(),
            1
        );
        db.close().await;
        let _ = std::fs::remove_file(file);
    }

    #[tokio::test]
    async fn issued_links_are_reused_until_they_expire() {
        let file = path("verification-expiry");
        let db = connect(&file).await.unwrap();
        upsert_user(&db, 42, None, "Alice", None, None)
            .await
            .unwrap();
        let code = issue_verification(&db, 42, VerificationPurpose::Admission, 300)
            .await
            .unwrap();
        assert_eq!(
            issue_verification(&db, 42, VerificationPurpose::Admission, 300)
                .await
                .unwrap(),
            code
        );
        sqlx::query("UPDATE turnstile_sessions SET expires_at=0")
            .execute(&db)
            .await
            .unwrap();
        assert_eq!(browser_verification(&db, &code).await.unwrap(), None);
        assert!(!mark_browser_verified(&db, &code).await.unwrap());
        assert_ne!(
            issue_verification(&db, 42, VerificationPurpose::Admission, 300)
                .await
                .unwrap(),
            code
        );
        db.close().await;
        let _ = std::fs::remove_file(file);
    }

    #[tokio::test]
    async fn verification_cannot_clear_a_new_or_permanent_ban() {
        let file = path("verification-ban");
        let db = connect(&file).await.unwrap();
        upsert_user(&db, 41, None, "Alice", None, None)
            .await
            .unwrap();
        let admission = issue_verification(&db, 41, VerificationPurpose::Admission, 300)
            .await
            .unwrap();
        assert!(mark_browser_verified(&db, &admission).await.unwrap());
        blacklist(&db, 41, "manual temporary", 1, false)
            .await
            .unwrap();
        assert_eq!(
            finish_verification(&db, 41, &admission, true, true)
                .await
                .unwrap(),
            None
        );
        let unblock = issue_verification(&db, 41, VerificationPurpose::Unblock, 300)
            .await
            .unwrap();
        assert!(mark_browser_verified(&db, &unblock).await.unwrap());
        blacklist(&db, 41, "manual permanent", 1, true)
            .await
            .unwrap();
        assert_eq!(
            finish_verification(&db, 41, &unblock, true, true)
                .await
                .unwrap(),
            None
        );
        let raced = issue_verification(&db, 41, VerificationPurpose::Unblock, 300)
            .await
            .unwrap();
        assert!(mark_browser_verified(&db, &raced).await.unwrap());
        assert_eq!(
            finish_verification(&db, 41, &raced, true, true)
                .await
                .unwrap(),
            None
        );
        assert_eq!(
            blacklist_status(&db, 41).await.unwrap(),
            Some((true, "manual permanent".into()))
        );
        assert!(!get_user(&db, 41).await.unwrap().unwrap().is_verified);
        db.close().await;
        let _ = std::fs::remove_file(file);
    }

    #[tokio::test]
    async fn verification_can_clear_a_temporary_ban() {
        let file = path("verification-unblock");
        let db = connect(&file).await.unwrap();
        blacklist(&db, 42, "temporary flood", 1, false)
            .await
            .unwrap();
        let code = issue_verification(&db, 42, VerificationPurpose::Unblock, 300)
            .await
            .unwrap();
        assert!(mark_browser_verified(&db, &code).await.unwrap());
        assert_eq!(
            finish_verification(&db, 42, &code, true, false)
                .await
                .unwrap(),
            None
        );
        assert_eq!(
            finish_verification(&db, 42, &code, true, true)
                .await
                .unwrap(),
            Some(VerificationPurpose::Unblock)
        );
        assert_eq!(blacklist_status(&db, 42).await.unwrap(), None);
        assert!(!get_user(&db, 42).await.unwrap().unwrap().is_verified);
        db.close().await;
        let _ = std::fs::remove_file(file);
    }

    #[tokio::test]
    async fn browser_verification_survives_restart_and_only_the_linked_user_can_consume_it_once() {
        let file = path("verification-confirmation");
        let db = connect(&file).await.unwrap();
        upsert_user(&db, 41, None, "Alice", None, None)
            .await
            .unwrap();
        upsert_user(&db, 42, None, "Bob", None, None).await.unwrap();
        let code = issue_verification(&db, 41, VerificationPurpose::Admission, 300)
            .await
            .unwrap();
        assert_eq!(
            finish_verification(&db, 41, &code, true, true)
                .await
                .unwrap(),
            None
        );
        assert!(reserve_verification_submit(&db, &code).await.unwrap());
        assert!(!reserve_verification_submit(&db, &code).await.unwrap());
        assert!(mark_browser_verified(&db, &code).await.unwrap());
        db.close().await;

        let db = connect(&file).await.unwrap();
        assert_eq!(browser_verification(&db, &code).await.unwrap(), Some(true));
        assert!(!get_user(&db, 41).await.unwrap().unwrap().is_verified);
        assert_eq!(
            finish_verification(&db, 42, &code, true, true)
                .await
                .unwrap(),
            None
        );
        let (first, second) = tokio::join!(
            finish_verification(&db, 41, &code, true, true),
            finish_verification(&db, 41, &code, true, true),
        );
        let results = [first.unwrap(), second.unwrap()];
        assert!(results.contains(&Some(VerificationPurpose::Admission)));
        assert!(results.contains(&None));
        assert!(get_user(&db, 41).await.unwrap().unwrap().is_verified);
        assert!(!get_user(&db, 42).await.unwrap().unwrap().is_verified);
        db.close().await;
        let _ = std::fs::remove_file(file);
    }

    #[tokio::test]
    async fn adds_missing_columns_to_legacy_tables() {
        let file = path("migration");
        let options = SqliteConnectOptions::new()
            .filename(&file)
            .create_if_missing(true);
        let legacy = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(options)
            .await
            .unwrap();
        sqlx::query("CREATE TABLE users (user_id INTEGER PRIMARY KEY, username TEXT, first_name TEXT NOT NULL, last_name TEXT, language_code TEXT, is_verified INTEGER DEFAULT 0, is_blacklisted INTEGER DEFAULT 0, thread_id INTEGER)").execute(&legacy).await.unwrap();
        sqlx::query("CREATE TABLE blacklist (user_id INTEGER PRIMARY KEY, reason TEXT NOT NULL, blocked_by INTEGER NOT NULL, blocked_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)").execute(&legacy).await.unwrap();
        legacy.close().await;
        let db = connect(&file).await.unwrap();
        let user_cols = sqlx::query("PRAGMA table_info(users)")
            .fetch_all(&db)
            .await
            .unwrap();
        let blacklist_cols = sqlx::query("PRAGMA table_info(blacklist)")
            .fetch_all(&db)
            .await
            .unwrap();
        assert!(
            user_cols
                .iter()
                .any(|r| r.get::<String, _>("name") == "blacklist_strikes")
        );
        assert!(
            blacklist_cols
                .iter()
                .any(|r| r.get::<String, _>("name") == "permanent")
        );
        db.close().await;
        let _ = std::fs::remove_file(file);
    }

    #[tokio::test]
    async fn migrates_legacy_database_without_losing_existing_records() {
        let file = path("legacy-schema");
        let options = SqliteConnectOptions::new()
            .filename(&file)
            .create_if_missing(true)
            .foreign_keys(true);
        let legacy = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(options)
            .await
            .unwrap();
        sqlx::raw_sql(include_str!("../tests/fixtures/legacy_schema.sql"))
            .execute(&legacy)
            .await
            .unwrap();
        sqlx::query("INSERT INTO users (user_id,username,first_name,last_name,language_code,is_verified,is_blacklisted,thread_id,message_count) VALUES (?,?,?,?,?,1,0,77,12)")
            .bind(842).bind("legacy_user").bind("Legacy").bind("User").bind("zh-hans")
            .execute(&legacy).await.unwrap();
        sqlx::query("INSERT INTO messages (user_id,message_id,thread_id,content,direction) VALUES (842,100,77,'历史消息','user_to_admin')")
            .execute(&legacy).await.unwrap();
        sqlx::query("INSERT INTO message_mappings (user_id,user_chat_id,user_message_id,admin_chat_id,admin_message_id,thread_id,origin_side) VALUES (842,842,100,-1007,200,77,'user')")
            .execute(&legacy).await.unwrap();
        sqlx::query("INSERT INTO blacklist (user_id,reason,blocked_by,permanent) VALUES (842,'legacy temporary',9,0)")
            .execute(&legacy).await.unwrap();
        sqlx::query("INSERT INTO verification_sessions (user_id,question,answer,expires_at) VALUES (842,'Legacy challenge','0','2099-01-01')")
            .execute(&legacy).await.unwrap();
        sqlx::query("INSERT INTO settings (key,value,description) VALUES ('autoreply_enabled','false','legacy setting')")
            .execute(&legacy).await.unwrap();
        sqlx::query(
            "INSERT INTO knowledge_base (title,content) VALUES ('遗留帮助','旧数据必须可读')",
        )
        .execute(&legacy)
        .await
        .unwrap();
        sqlx::query("INSERT INTO statistics (stat_date,total_users,messages_sent) VALUES ('2026-01-01',1,12)")
            .execute(&legacy).await.unwrap();
        legacy.close().await;

        let db = connect(&file).await.unwrap();
        let user = get_user(&db, 842).await.unwrap().unwrap();
        assert_eq!(user.username.as_deref(), Some("legacy_user"));
        assert_eq!(user.thread_id, Some(77));
        assert!(user.is_verified);
        assert_eq!(
            sqlx::query_scalar::<_, i64>(
                "SELECT COUNT(*) FROM sqlite_master WHERE name='verification_sessions'"
            )
            .fetch_one(&db)
            .await
            .unwrap(),
            0
        );
        assert_eq!(
            mapping_for_user_message(&db, 842, 100)
                .await
                .unwrap()
                .unwrap()
                .admin_message_id,
            200
        );
        assert_eq!(
            blacklist_status(&db, 842).await.unwrap(),
            Some((false, "legacy temporary".into()))
        );
        assert_eq!(
            setting(&db, "autoreply_enabled").await.unwrap().as_deref(),
            Some("false")
        );
        assert_eq!(
            knowledge_list(&db).await.unwrap(),
            vec![(1, "遗留帮助".into(), "旧数据必须可读".into())]
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM messages WHERE user_id=842")
                .fetch_one(&db)
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>(
                "SELECT messages_sent FROM statistics WHERE stat_date='2026-01-01'"
            )
            .fetch_one(&db)
            .await
            .unwrap(),
            12
        );
        db.close().await;
        let _ = std::fs::remove_file(file);
    }
}
