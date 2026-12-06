use anyhow::Result;
use sqlx::{
    QueryBuilder, Row, Sqlite, SqlitePool,
    sqlite::{
        SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteRow, SqliteSynchronous,
    },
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
        .journal_mode(SqliteJournalMode::Wal)
        .synchronous(SqliteSynchronous::Full)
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
        "CREATE TABLE IF NOT EXISTS message_mappings (id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER NOT NULL, user_chat_id INTEGER NOT NULL, user_message_id INTEGER NOT NULL, admin_chat_id INTEGER NOT NULL, admin_message_id INTEGER NOT NULL, thread_id INTEGER NOT NULL, origin_side TEXT NOT NULL CHECK (origin_side IN ('user', 'admin')), created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, UNIQUE (user_chat_id, user_message_id), UNIQUE (admin_chat_id, admin_message_id), FOREIGN KEY (user_id) REFERENCES users(user_id) ON DELETE CASCADE)",
        "CREATE INDEX IF NOT EXISTS idx_message_mappings_user ON message_mappings(user_id)",
        "CREATE INDEX IF NOT EXISTS idx_message_mappings_thread ON message_mappings(thread_id)",
        "CREATE TABLE IF NOT EXISTS blacklist (user_id INTEGER PRIMARY KEY, reason TEXT NOT NULL, blocked_by INTEGER NOT NULL, blocked_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP, permanent INTEGER DEFAULT 0, FOREIGN KEY (user_id) REFERENCES users(user_id) ON DELETE CASCADE)",
        "CREATE INDEX IF NOT EXISTS idx_blacklist_blocked_at ON blacklist(blocked_at)",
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
    sqlx::query(
        "UPDATE users SET is_blacklisted=EXISTS (SELECT 1 FROM blacklist b WHERE b.user_id=users.user_id)
         WHERE COALESCE(is_blacklisted,-1)<>EXISTS (SELECT 1 FROM blacklist b WHERE b.user_id=users.user_id)",
    )
    .execute(db).await?;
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
    let row = sqlx::query(
        "INSERT INTO users (user_id,username,first_name,last_name,language_code,last_active)
         VALUES (?,?,?,?,?,CURRENT_TIMESTAMP) ON CONFLICT(user_id) DO UPDATE SET
         username=excluded.username,first_name=excluded.first_name,last_name=excluded.last_name,
         language_code=excluded.language_code,last_active=CURRENT_TIMESTAMP
         RETURNING user_id,first_name,username,last_name,is_verified,thread_id",
    )
    .bind(user_id)
    .bind(username)
    .bind(first_name)
    .bind(last_name)
    .bind(language)
    .fetch_one(db)
    .await?;
    Ok(user_from_row(row))
}
pub async fn get_user(db: &SqlitePool, id: i64) -> Result<Option<User>> {
    Ok(sqlx::query(
        "SELECT user_id,first_name,username,last_name,is_verified,thread_id FROM users WHERE user_id=?",
    )
    .bind(id)
    .fetch_optional(db)
    .await?
    .map(user_from_row))
}

fn user_from_row(r: SqliteRow) -> User {
    User {
        user_id: r.get(0),
        first_name: r.get(1),
        username: r.get(2),
        last_name: r.get(3),
        is_verified: r.get::<i64, _>(4) != 0,
        thread_id: r.get(5),
    }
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
    Ok(
        sqlx::query_as("SELECT (SELECT COUNT(*) FROM users),(SELECT COUNT(*) FROM blacklist)")
            .fetch_one(db)
            .await?,
    )
}

fn page_offset(page: usize, per_page: i64) -> Result<i64> {
    anyhow::ensure!(per_page > 0, "per_page must be positive");
    Ok(i64::try_from(page.saturating_sub(1))
        .unwrap_or(i64::MAX)
        .saturating_mul(per_page))
}
pub async fn users_page(
    db: &SqlitePool,
    page: usize,
    per_page: i64,
) -> Result<(Vec<(i64, String, Option<String>, bool, i64)>, i64)> {
    let total = sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM users")
        .fetch_one(db)
        .await?;
    let rows=sqlx::query("SELECT user_id,first_name,username,is_blacklisted,message_count FROM users ORDER BY created_at DESC LIMIT ? OFFSET ?").bind(per_page).bind(page_offset(page, per_page)?).fetch_all(db).await?;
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
    let rows=sqlx::query("SELECT b.user_id,COALESCE(u.first_name,''),u.username,b.reason,b.permanent FROM blacklist b LEFT JOIN users u ON b.user_id=u.user_id ORDER BY b.blocked_at DESC LIMIT ? OFFSET ?").bind(per_page).bind(page_offset(page, per_page)?).fetch_all(db).await?;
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
pub async fn save_mappings(db: &SqlitePool, mappings: &[Mapping]) -> Result<()> {
    if mappings.is_empty() {
        return Ok(());
    }
    anyhow::ensure!(
        mappings
            .iter()
            .all(|m| matches!(m.origin_side.as_str(), "user" | "admin")),
        "origin_side must be either 'user' or 'admin'"
    );
    let mut tx = db.begin().await?;
    // 896 parameters per statement, including on SQLite builds with a 999 limit.
    for batch in mappings.chunks(128) {
        let mut query = QueryBuilder::<Sqlite>::new(
            "WITH incoming (user_id,user_chat_id,user_message_id,admin_chat_id,admin_message_id,thread_id,origin_side) AS (",
        );
        query.push_values(batch, |mut row, m| {
            row.push_bind(m.user_id)
                .push_bind(m.user_chat_id)
                .push_bind(m.user_message_id)
                .push_bind(m.admin_chat_id)
                .push_bind(m.admin_message_id)
                .push_bind(m.thread_id)
                .push_bind(&m.origin_side);
        });
        query.push(
            ") INSERT INTO message_mappings
             (user_id,user_chat_id,user_message_id,admin_chat_id,admin_message_id,thread_id,origin_side)
             SELECT i.* FROM incoming i JOIN users u ON u.user_id=i.user_id AND u.thread_id=i.thread_id
             WHERE true
             ON CONFLICT(user_chat_id,user_message_id) DO UPDATE SET user_id=excluded.user_id
             WHERE message_mappings.user_id=excluded.user_id
               AND message_mappings.admin_chat_id=excluded.admin_chat_id
               AND message_mappings.admin_message_id=excluded.admin_message_id
               AND message_mappings.thread_id=excluded.thread_id
               AND message_mappings.origin_side=excluded.origin_side",
        );
        let saved = query.build().execute(&mut *tx).await?;
        anyhow::ensure!(
            saved.rows_affected() == batch.len() as u64,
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
        // The opposite endpoint is covered by its UNIQUE constraint.
        if user.as_ref() != Some(expected) {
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
    Ok(
        sqlx::query_as::<_, (i64, i64, i32, i64, i32, i64, String)>(&sql)
            .bind(chat)
            .bind(msg)
            .fetch_optional(db)
            .await?
            .map(mapping_from_tuple),
    )
}
pub async fn user_for_thread(db: &SqlitePool, thread: i64) -> Result<Option<User>> {
    Ok(sqlx::query(
        "SELECT user_id,first_name,username,last_name,is_verified,thread_id FROM users WHERE thread_id=?",
    )
    .bind(thread)
    .fetch_optional(db)
    .await?
    .map(user_from_row))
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
mod properties;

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
    async fn out_of_range_pages_are_empty() {
        let directory = tempfile::tempdir().unwrap();
        let db = connect(directory.path().join("pages.db").to_str().unwrap())
            .await
            .unwrap();
        upsert_user(&db, 1, None, "Example", None, None)
            .await
            .unwrap();
        for page in [usize::MAX, i64::MAX as usize / 5 + 2] {
            assert!(users_page(&db, page, 5).await.unwrap().0.is_empty());
            assert!(blacklist_page(&db, page, 5).await.unwrap().0.is_empty());
        }
        db.close().await;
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
    async fn preserves_user_and_message_mappings_across_reopen() {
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
            sqlx::query_scalar::<_, String>(
                "SELECT value FROM settings WHERE key='autoreply_enabled'"
            )
            .fetch_one(&db)
            .await
            .unwrap(),
            "false"
        );
        assert_eq!(
            sqlx::query_as::<_, (i64, String, String)>(
                "SELECT id,title,content FROM knowledge_base"
            )
            .fetch_all(&db)
            .await
            .unwrap(),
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
