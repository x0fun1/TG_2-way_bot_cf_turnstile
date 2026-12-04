-- SQLite schema shipped before the Rust migration, captured at commit 855dec0.
-- Keep this schema to test upgrades of existing databases.

CREATE TABLE IF NOT EXISTS users (
    user_id INTEGER PRIMARY KEY,
    username TEXT,
    first_name TEXT NOT NULL,
    last_name TEXT,
    language_code TEXT,
    is_verified INTEGER DEFAULT 0,
    is_blacklisted INTEGER DEFAULT 0,
    blacklist_strikes INTEGER DEFAULT 0 NOT NULL,
    thread_id INTEGER,
    verification_attempts INTEGER DEFAULT 0,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    last_active TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    message_count INTEGER DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_users_username ON users(username);

CREATE INDEX IF NOT EXISTS idx_users_verified ON users(is_verified);

CREATE INDEX IF NOT EXISTS idx_users_blacklisted ON users(is_blacklisted);

CREATE INDEX IF NOT EXISTS idx_users_thread ON users(thread_id);

CREATE TABLE IF NOT EXISTS messages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id INTEGER NOT NULL,
    message_id INTEGER NOT NULL,
    thread_id INTEGER,
    content TEXT,
    media_type TEXT,
    media_file_id TEXT,
    direction TEXT NOT NULL,
    is_forwarded INTEGER DEFAULT 0,
    reply_to_message_id INTEGER,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (user_id) REFERENCES users(user_id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_messages_user ON messages(user_id);

CREATE INDEX IF NOT EXISTS idx_messages_thread ON messages(thread_id);

CREATE INDEX IF NOT EXISTS idx_messages_direction ON messages(direction);

CREATE INDEX IF NOT EXISTS idx_messages_created ON messages(created_at);

CREATE TABLE IF NOT EXISTS message_mappings (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id INTEGER NOT NULL,
    user_chat_id INTEGER NOT NULL,
    user_message_id INTEGER NOT NULL,
    admin_chat_id INTEGER NOT NULL,
    admin_message_id INTEGER NOT NULL,
    thread_id INTEGER NOT NULL,
    origin_side TEXT NOT NULL CHECK (origin_side IN ('user', 'admin')),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (user_chat_id, user_message_id),
    UNIQUE (admin_chat_id, admin_message_id),
    FOREIGN KEY (user_id) REFERENCES users(user_id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_message_mappings_user ON message_mappings(user_id);

CREATE INDEX IF NOT EXISTS idx_message_mappings_thread ON message_mappings(thread_id);

CREATE TABLE IF NOT EXISTS blacklist (
    user_id INTEGER PRIMARY KEY,
    reason TEXT NOT NULL,
    blocked_by INTEGER NOT NULL,
    blocked_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    permanent INTEGER DEFAULT 0,
    unblock_question TEXT,
    unblock_answer TEXT,
    unblock_attempts INTEGER DEFAULT 0,
    last_unblock_attempt TIMESTAMP,
    FOREIGN KEY (user_id) REFERENCES users(user_id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_blacklist_blocked_at ON blacklist(blocked_at);

CREATE TABLE IF NOT EXISTS admins (
    user_id INTEGER PRIMARY KEY,
    username TEXT,
    first_name TEXT,
    added_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    added_by INTEGER,
    is_active INTEGER DEFAULT 1,
    permissions TEXT DEFAULT 'all'
);

CREATE INDEX IF NOT EXISTS idx_admins_active ON admins(is_active);

CREATE TABLE IF NOT EXISTS verification_sessions (
    user_id INTEGER PRIMARY KEY,
    question TEXT NOT NULL,
    answer TEXT NOT NULL,
    attempts INTEGER DEFAULT 0,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    expires_at TIMESTAMP NOT NULL,
    FOREIGN KEY (user_id) REFERENCES users(user_id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_verification_expires ON verification_sessions(expires_at);

CREATE TABLE IF NOT EXISTS settings (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    description TEXT,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS statistics (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    stat_date DATE NOT NULL,
    total_users INTEGER DEFAULT 0,
    active_users INTEGER DEFAULT 0,
    messages_sent INTEGER DEFAULT 0,
    messages_received INTEGER DEFAULT 0,
    verifications_passed INTEGER DEFAULT 0,
    verifications_failed INTEGER DEFAULT 0,
    users_blocked INTEGER DEFAULT 0,
    users_unblocked INTEGER DEFAULT 0,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(stat_date)
);

CREATE INDEX IF NOT EXISTS idx_statistics_date ON statistics(stat_date);

CREATE TABLE IF NOT EXISTS filtered_messages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id INTEGER NOT NULL,
    message_id INTEGER NOT NULL,
    content TEXT,
    reason TEXT,
    media_type TEXT,
    media_file_id TEXT,
    filtered_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (user_id) REFERENCES users(user_id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_filtered_messages_user_id ON filtered_messages(user_id);

CREATE TABLE IF NOT EXISTS knowledge_base (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    title TEXT NOT NULL,
    content TEXT NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_knowledge_base_title ON knowledge_base(title);

CREATE TABLE IF NOT EXISTS exemptions (
    user_id INTEGER PRIMARY KEY,
    is_permanent INTEGER DEFAULT 0,
    expires_at TIMESTAMP,
    exempted_by INTEGER NOT NULL,
    reason TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (user_id) REFERENCES users(user_id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_exemptions_expires ON exemptions(expires_at);

CREATE INDEX IF NOT EXISTS idx_exemptions_permanent ON exemptions(is_permanent);
