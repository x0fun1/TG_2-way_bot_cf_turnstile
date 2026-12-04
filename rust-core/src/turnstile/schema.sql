CREATE TABLE IF NOT EXISTS turnstile_sessions (
    user_id INTEGER PRIMARY KEY REFERENCES users(user_id) ON DELETE CASCADE,
    code TEXT NOT NULL UNIQUE,
    purpose TEXT NOT NULL CHECK (purpose IN ('admission', 'unblock')),
    expires_at INTEGER NOT NULL,
    passed INTEGER NOT NULL DEFAULT 0,
    next_submit_at INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_turnstile_expiry ON turnstile_sessions(expires_at);
DROP TABLE IF EXISTS verification_sessions;
DROP TABLE IF EXISTS verification_cooldowns;
