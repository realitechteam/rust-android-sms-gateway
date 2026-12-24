//! SQLite persistence for messages, the inbox and webhooks.
//!
//! One connection behind a mutex. SQLite is the source of truth: nothing is
//! cached in RAM, so a restart of the app or the phone loses nothing.

use std::path::Path;
use std::sync::Mutex;

use rusqlite::types::Value as SqlValue;
use rusqlite::{params, params_from_iter, Connection, OptionalExtension};

use crate::{Incoming, Message, Recipient, State, Webhook};

/// Bump when the schema changes, and add a step to `migrate`.
const SCHEMA_VERSION: i32 = 1;

pub type Result<T> = rusqlite::Result<T>;

pub struct Store {
    conn: Mutex<Connection>,
}

/// Filters for GET /message. All fields optional.
#[derive(Default, Debug)]
pub struct MessageQuery {
    pub state: Option<State>,
    pub from: Option<u64>,
    pub to: Option<u64>,
    pub limit: u32,
    pub offset: u32,
}

/// Filters for GET /inbox. All fields optional.
#[derive(Default, Debug)]
pub struct InboxQuery {
    pub phone_number: Option<String>,
    pub from: Option<u64>,
    pub to: Option<u64>,
    pub limit: u32,
    pub offset: u32,
}

impl Store {
    /// Opens (or creates) the database. If the file is unreadable or corrupt
    /// it is renamed aside and a fresh one is created, so the gateway still
    /// starts instead of crash-looping.
    pub fn open(path: &Path) -> Result<Store> {
        match Self::open_inner(path) {
            Ok(s) => Ok(s),
            Err(e) => {
                let aside = path.with_extension(format!("corrupt-{}", crate::now_ms()));
                crate::alog(&format!("database {} unusable ({e}); moving it to {}", path.display(), aside.display()));
                let _ = std::fs::rename(path, &aside);
                let _ = std::fs::remove_file(path.with_extension("db-wal"));
                let _ = std::fs::remove_file(path.with_extension("db-shm"));
                Self::open_inner(path)
            }
        }
    }

    fn open_inner(path: &Path) -> Result<Store> {
        if let Some(dir) = path.parent() {
            let _ = std::fs::create_dir_all(dir);
        }
        let conn = Connection::open(path)?;
        // WAL survives power loss and lets reads run during a write.
        // NORMAL sync is durable across app crashes; on sudden power loss
        // at most the last few commits can be lost.
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        Self::init(conn)
    }

    #[cfg(test)]
    pub fn open_in_memory() -> Result<Store> {
        Self::init(Connection::open_in_memory()?)
    }

    fn init(conn: Connection) -> Result<Store> {
        conn.busy_timeout(std::time::Duration::from_secs(5))?;
        conn.pragma_update(None, "foreign_keys", "ON")?;
        // Catches a corrupt file here, where `open` can recover from it.
        let check: String = conn.query_row("PRAGMA quick_check", [], |r| r.get(0))?;
        if check != "ok" {
            return Err(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_CORRUPT),
                Some(check),
            ));
        }
        migrate(&conn)?;
        Ok(Store { conn: Mutex::new(conn) })
    }

    fn conn(&self) -> std::sync::MutexGuard<'_, Connection> {
        // A panic while holding the lock cannot leave SQLite inconsistent
        // (transactions roll back), so a poisoned lock is safe to reuse.
        self.conn.lock().unwrap_or_else(|p| p.into_inner())
    }

    // ------------------------------------------------------------ messages

    pub fn insert_message(&self, m: &Message) -> Result<()> {
        let mut conn = self.conn();
        let tx = conn.transaction()?;
        tx.execute(
            "INSERT INTO messages (id, text, state, created_at) VALUES (?1, ?2, ?3, ?4)",
            params![m.id, m.text, m.state.as_str(), m.created_at as i64],
        )?;
        for (i, r) in m.recipients.iter().enumerate() {
            tx.execute(
                "INSERT INTO recipients (message_id, idx, phone_number, state, error, updated_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![m.id, i as i64, r.phone_number, r.state.as_str(), r.error, m.created_at as i64],
            )?;
        }
        tx.commit()
    }

    pub fn get_message(&self, id: &str) -> Result<Option<Message>> {
        let conn = self.conn();
        let row = conn
            .query_row(
                "SELECT id, text, state, created_at FROM messages WHERE id = ?1",
                [id],
                message_from_row,
            )
            .optional()?;
        match row {
            Some(mut m) => {
                m.recipients = load_recipients(&conn, &m.id)?;
                Ok(Some(m))
            }
            None => Ok(None),
        }
    }

    /// Newest first. Returns the page and the total number of matches.
    pub fn list_messages(&self, q: &MessageQuery) -> Result<(Vec<Message>, u64)> {
        let conn = self.conn();
        let mut wh = Vec::new();
        let mut args: Vec<SqlValue> = Vec::new();
        if let Some(s) = q.state {
            wh.push("state = ?".to_string());
            args.push(SqlValue::Text(s.as_str().into()));
        }
        push_range(&mut wh, &mut args, "created_at", q.from, q.to);
        let where_sql = where_clause(&wh);

        let total: i64 = conn.query_row(
            &format!("SELECT COUNT(*) FROM messages{where_sql}"),
            params_from_iter(args.iter()),
            |r| r.get(0),
        )?;
        args.push(SqlValue::Integer(q.limit as i64));
        args.push(SqlValue::Integer(q.offset as i64));
        let mut stmt = conn.prepare(&format!(
            "SELECT id, text, state, created_at FROM messages{where_sql}
             ORDER BY created_at DESC, id DESC LIMIT ? OFFSET ?"
        ))?;
        let mut list = stmt
            .query_map(params_from_iter(args.iter()), message_from_row)?
            .collect::<Result<Vec<_>>>()?;
        for m in &mut list {
            m.recipients = load_recipients(&conn, &m.id)?;
        }
        Ok((list, total as u64))
    }

    pub fn delete_message(&self, id: &str) -> Result<bool> {
        Ok(self.conn().execute("DELETE FROM messages WHERE id = ?1", [id])? > 0)
    }

    /// Applies a sent/delivered/failed report to one recipient. States never
    /// move backwards (a late "Sent" must not undo "Delivered") and Failed is
    /// final. Returns the message if the recipient's state changed.
    pub fn set_recipient_state(
        &self,
        id: &str,
        idx: usize,
        state: State,
        err: Option<&str>,
        now: u64,
    ) -> Result<Option<Message>> {
        let mut conn = self.conn();
        let tx = conn.transaction()?;
        let current: Option<String> = tx
            .query_row(
                "SELECT state FROM recipients WHERE message_id = ?1 AND idx = ?2",
                params![id, idx as i64],
                |r| r.get(0),
            )
            .optional()?;
        let Some(current) = current.and_then(|s| State::from_db(&s)) else {
            return Ok(None);
        };
        if current == State::Failed || (state != State::Failed && state.rank() <= current.rank()) {
            return Ok(None);
        }
        tx.execute(
            "UPDATE recipients SET state = ?1, error = ?2, updated_at = ?3 WHERE message_id = ?4 AND idx = ?5",
            params![state.as_str(), err, now as i64, id, idx as i64],
        )?;
        let msg = refresh_message_state(&tx, id)?;
        tx.commit()?;
        Ok(msg)
    }

    /// Fails every recipient still before "Sent" whose message is older than
    /// `timeout_ms`. Returns the messages that changed.
    pub fn expire_stuck(&self, now: u64, timeout_ms: u64, reason: &str) -> Result<Vec<Message>> {
        let Some(cutoff) = now.checked_sub(timeout_ms) else { return Ok(Vec::new()) };
        self.fail_where(
            "state IN ('Pending', 'Processed')
             AND message_id IN (SELECT id FROM messages WHERE created_at <= ?1)",
            Some(cutoff),
            now,
            reason,
        )
    }

    /// Called once at startup: anything still Pending was never handed to
    /// Android before the app stopped. It is failed, not resent, because a
    /// resend could deliver the same (billed) SMS twice.
    pub fn fail_interrupted(&self, now: u64, reason: &str) -> Result<Vec<Message>> {
        self.fail_where("state = 'Pending'", None, now, reason)
    }

    /// `cond` filters `recipients` and may use `?1` for `cutoff`.
    fn fail_where(&self, cond: &str, cutoff: Option<u64>, now: u64, reason: &str) -> Result<Vec<Message>> {
        let mut conn = self.conn();
        let tx = conn.transaction()?;
        let ids: Vec<String> = {
            let mut stmt = tx.prepare(&format!("SELECT DISTINCT message_id FROM recipients WHERE {cond}"))?;
            let args: Vec<i64> = cutoff.map(|c| c as i64).into_iter().collect();
            let rows = stmt.query_map(params_from_iter(args), |r| r.get(0))?;
            rows.collect::<Result<_>>()?
        };
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        tx.execute(
            &format!("UPDATE recipients SET state = 'Failed', error = ?2, updated_at = ?3 WHERE {cond}"),
            params![cutoff.unwrap_or(0) as i64, reason, now as i64],
        )?;
        let mut changed = Vec::new();
        for id in &ids {
            if let Some(m) = refresh_message_state(&tx, id)? {
                changed.push(m);
            }
        }
        tx.commit()?;
        Ok(changed)
    }

    // --------------------------------------------------------------- inbox

    pub fn insert_incoming(&self, m: &Incoming) -> Result<()> {
        self.conn().execute(
            "INSERT INTO inbox (id, phone_number, message, received_at) VALUES (?1, ?2, ?3, ?4)",
            params![m.id, m.phone_number, m.message, m.received_at as i64],
        )?;
        Ok(())
    }

    /// Newest first. Returns the page and the total number of matches.
    pub fn list_inbox(&self, q: &InboxQuery) -> Result<(Vec<Incoming>, u64)> {
        let conn = self.conn();
        let mut wh = Vec::new();
        let mut args: Vec<SqlValue> = Vec::new();
        if let Some(p) = &q.phone_number {
            wh.push("phone_number = ?".to_string());
            args.push(SqlValue::Text(p.clone()));
        }
        push_range(&mut wh, &mut args, "received_at", q.from, q.to);
        let where_sql = where_clause(&wh);

        let total: i64 = conn.query_row(
            &format!("SELECT COUNT(*) FROM inbox{where_sql}"),
            params_from_iter(args.iter()),
            |r| r.get(0),
        )?;
        args.push(SqlValue::Integer(q.limit as i64));
        args.push(SqlValue::Integer(q.offset as i64));
        let mut stmt = conn.prepare(&format!(
            "SELECT id, phone_number, message, received_at FROM inbox{where_sql}
             ORDER BY received_at DESC, id DESC LIMIT ? OFFSET ?"
        ))?;
        let list = stmt
            .query_map(params_from_iter(args.iter()), |r| {
                Ok(Incoming {
                    id: r.get(0)?,
                    phone_number: r.get(1)?,
                    message: r.get(2)?,
                    received_at: r.get::<_, i64>(3)? as u64,
                })
            })?
            .collect::<Result<Vec<_>>>()?;
        Ok((list, total as u64))
    }

    pub fn delete_incoming(&self, id: &str) -> Result<bool> {
        Ok(self.conn().execute("DELETE FROM inbox WHERE id = ?1", [id])? > 0)
    }

    // ------------------------------------------------------------ webhooks

    pub fn list_webhooks(&self) -> Result<Vec<Webhook>> {
        let conn = self.conn();
        let mut stmt = conn.prepare("SELECT id, url, event FROM webhooks ORDER BY created_at, id")?;
        let list = stmt
            .query_map([], |r| Ok(Webhook { id: r.get(0)?, url: r.get(1)?, event: r.get(2)? }))?
            .collect::<Result<Vec<_>>>()?;
        Ok(list)
    }

    pub fn insert_webhook(&self, w: &Webhook, now: u64) -> Result<()> {
        self.conn().execute(
            "INSERT INTO webhooks (id, url, event, created_at) VALUES (?1, ?2, ?3, ?4)",
            params![w.id, w.url, w.event, now as i64],
        )?;
        Ok(())
    }

    pub fn delete_webhook(&self, id: &str) -> Result<bool> {
        Ok(self.conn().execute("DELETE FROM webhooks WHERE id = ?1", [id])? > 0)
    }

    // ----------------------------------------------------------- retention

    /// Deletes messages and inbox entries older than `cutoff` (ms).
    /// Returns (messages, inbox entries) removed.
    pub fn purge_before(&self, cutoff: u64) -> Result<(usize, usize)> {
        let conn = self.conn();
        let m = conn.execute("DELETE FROM messages WHERE created_at < ?1", [cutoff as i64])?;
        let i = conn.execute("DELETE FROM inbox WHERE received_at < ?1", [cutoff as i64])?;
        Ok((m, i))
    }
}

// ------------------------------------------------------------------ helpers

fn migrate(conn: &Connection) -> Result<()> {
    let version: i32 = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
    if version > SCHEMA_VERSION {
        crate::alog(&format!("database schema v{version} is newer than this app (v{SCHEMA_VERSION})"));
        return Ok(());
    }
    if version < 1 {
        conn.execute_batch(
            "BEGIN;
             CREATE TABLE messages (
                 id         TEXT PRIMARY KEY,
                 text       TEXT NOT NULL,
                 state      TEXT NOT NULL,
                 created_at INTEGER NOT NULL
             );
             CREATE INDEX messages_created_at ON messages (created_at);
             CREATE TABLE recipients (
                 message_id   TEXT NOT NULL REFERENCES messages (id) ON DELETE CASCADE,
                 idx          INTEGER NOT NULL,
                 phone_number TEXT NOT NULL,
                 state        TEXT NOT NULL,
                 error        TEXT,
                 updated_at   INTEGER NOT NULL,
                 PRIMARY KEY (message_id, idx)
             );
             CREATE INDEX recipients_state ON recipients (state);
             CREATE TABLE inbox (
                 id           TEXT PRIMARY KEY,
                 phone_number TEXT NOT NULL,
                 message      TEXT NOT NULL,
                 received_at  INTEGER NOT NULL
             );
             CREATE INDEX inbox_received_at ON inbox (received_at);
             CREATE TABLE webhooks (
                 id         TEXT PRIMARY KEY,
                 url        TEXT NOT NULL,
                 event      TEXT NOT NULL,
                 created_at INTEGER NOT NULL
             );
             PRAGMA user_version = 1;
             COMMIT;",
        )?;
    }
    Ok(())
}

fn message_from_row(r: &rusqlite::Row) -> Result<Message> {
    let state: String = r.get(2)?;
    Ok(Message {
        id: r.get(0)?,
        text: r.get(1)?,
        state: State::from_db(&state).unwrap_or(State::Failed),
        created_at: r.get::<_, i64>(3)? as u64,
        recipients: Vec::new(),
    })
}

fn load_recipients(conn: &Connection, id: &str) -> Result<Vec<Recipient>> {
    let mut stmt = conn.prepare_cached(
        "SELECT phone_number, state, error FROM recipients WHERE message_id = ?1 ORDER BY idx",
    )?;
    let list = stmt
        .query_map([id], |r| {
            let state: String = r.get(1)?;
            Ok(Recipient {
                phone_number: r.get(0)?,
                state: State::from_db(&state).unwrap_or(State::Failed),
                error: r.get(2)?,
            })
        })?
        .collect::<Result<Vec<_>>>()?;
    Ok(list)
}

/// Recomputes a message's overall state from its recipients and stores it.
/// Returns the full message.
fn refresh_message_state(conn: &Connection, id: &str) -> Result<Option<Message>> {
    let Some(mut m) = conn
        .query_row("SELECT id, text, state, created_at FROM messages WHERE id = ?1", [id], message_from_row)
        .optional()?
    else {
        return Ok(None);
    };
    m.recipients = load_recipients(conn, id)?;
    m.recompute_state();
    conn.execute("UPDATE messages SET state = ?1 WHERE id = ?2", params![m.state.as_str(), id])?;
    Ok(Some(m))
}

fn push_range(wh: &mut Vec<String>, args: &mut Vec<SqlValue>, col: &str, from: Option<u64>, to: Option<u64>) {
    if let Some(f) = from {
        wh.push(format!("{col} >= ?"));
        args.push(SqlValue::Integer(f as i64));
    }
    if let Some(t) = to {
        wh.push(format!("{col} <= ?"));
        args.push(SqlValue::Integer(t as i64));
    }
}

fn where_clause(parts: &[String]) -> String {
    if parts.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", parts.join(" AND "))
    }
}
