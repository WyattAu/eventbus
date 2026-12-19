//! SQLite-backed event persistence.

use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};
use std::path::Path;
use std::sync::Mutex;

/// Error configuring or reading SQLite connection pragmas.
#[derive(Debug, thiserror::Error)]
pub enum PragmaError {
    /// The pragma name is not a bare lowercase SQLite identifier.
    #[error("invalid pragma name {0:?}: expected [a-z_]+")]
    InvalidName(String),
    /// The pragma value contains characters that could extend the statement.
    #[error("invalid value for pragma {name:?}: {value:?} (expected [A-Za-z0-9_-]+)")]
    InvalidValue {
        /// Pragma name.
        name: String,
        /// Rejected value.
        value: String,
    },
    /// SQLite rejected the pragma statement or readback.
    #[error(transparent)]
    Sqlite(#[from] rusqlite::Error),
}

/// Validate a pragma name: bare SQLite identifier, `[a-z_]+`.
fn validate_pragma_name(name: &str) -> Result<(), PragmaError> {
    if !name.is_empty() && name.bytes().all(|b| b.is_ascii_lowercase() || b == b'_') {
        Ok(())
    } else {
        Err(PragmaError::InvalidName(name.to_string()))
    }
}

/// Validate a pragma value: `[A-Za-z0-9_-]+`, which covers every numeric,
/// enum and boolean value SQLite pragmas take and cannot terminate the
/// statement.
fn validate_pragma_value(name: &str, value: &str) -> Result<(), PragmaError> {
    if !value.is_empty()
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        Ok(())
    } else {
        Err(PragmaError::InvalidValue {
            name: name.to_string(),
            value: value.to_string(),
        })
    }
}

/// Apply `PRAGMA name = value` on `conn`.
///
/// Setting a pragma may or may not return a row (`journal_mode` and
/// `busy_timeout` do, `synchronous` does not), so the statement is run
/// through [`Connection::prepare`] and any result row is consumed;
/// `execute_batch` would reject the row-returning ones.
fn apply_pragma(conn: &Connection, name: &str, value: &str) -> Result<(), PragmaError> {
    validate_pragma_name(name)?;
    validate_pragma_value(name, value)?;
    let mut stmt = conn.prepare(&format!("PRAGMA {name} = {value}"))?;
    let mut rows = stmt.query([])?;
    let _ = rows.next()?;
    Ok(())
}

/// A persisted event stored in SQLite.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PersistedEvent {
    /// Unique event identifier.
    pub id: u64,
    /// The event topic.
    pub topic: String,
    /// Serialized event payload.
    pub payload: Vec<u8>,
    /// Timestamp in milliseconds since Unix epoch.
    pub timestamp_ms: u64,
}

/// Schema shared by file-backed and in-memory stores.
///
/// `idx_topic_ts` serves the topic-filtered reads: equality on the leading
/// column plus an ordered range on the second (`get_events`), and the
/// reverse scan for `get_latest`. `idx_timestamp` still serves the
/// unfiltered replay scan and retention deletes. All statements are
/// `IF NOT EXISTS`, so opening an older database migrates it in place.
const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS events (
        id INTEGER PRIMARY KEY,
        topic TEXT NOT NULL,
        payload BLOB NOT NULL,
        timestamp_ms INTEGER NOT NULL
    );
    CREATE INDEX IF NOT EXISTS idx_topic ON events(topic);
    CREATE INDEX IF NOT EXISTS idx_timestamp ON events(timestamp_ms);
    CREATE INDEX IF NOT EXISTS idx_topic_ts ON events(topic, timestamp_ms);";

/// SQLite-backed event store for durable event persistence.
pub struct SqliteStore {
    conn: Mutex<Connection>,
    next_id: std::sync::atomic::AtomicU64,
}

impl SqliteStore {
    /// Open or create a SQLite database at the given path.
    pub fn new(path: impl AsRef<Path>) -> Result<Self, rusqlite::Error> {
        let conn = Connection::open(path)?;
        Self::init(conn)
    }

    /// Open or create a SQLite database at the given path, applying the
    /// connection `pragmas` (name, value pairs) in order before the schema
    /// is initialized.
    ///
    /// Pragma names must match `[a-z_]+` and values `[A-Za-z0-9_-]+`;
    /// anything else is rejected so a pragma can never inject SQL.
    /// Per-connection settings (`synchronous`, `cache_size`, `mmap_size`,
    /// `temp_store`, `busy_timeout`) affect only this store's connection;
    /// `journal_mode` is stored in the database file and persists.
    ///
    /// # Errors
    /// Returns [`PragmaError`] for an invalid pragma, a pragma SQLite
    /// rejects, or a failed open/schema initialization.
    pub fn open_with_pragmas(
        path: impl AsRef<Path>,
        pragmas: &[(&str, &str)],
    ) -> Result<Self, PragmaError> {
        let conn = Connection::open(path)?;
        for (name, value) in pragmas {
            apply_pragma(&conn, name, value)?;
        }
        Self::init(conn).map_err(PragmaError::from)
    }

    /// Initialize the schema and sequence counter on an open connection.
    fn init(conn: Connection) -> Result<Self, rusqlite::Error> {
        conn.execute_batch(SCHEMA)?;
        let max_id: u64 = conn
            .query_row("SELECT COALESCE(MAX(id), 0) FROM events", [], |row| {
                row.get(0)
            })
            .unwrap_or(0);
        Ok(Self {
            conn: Mutex::new(conn),
            next_id: std::sync::atomic::AtomicU64::new(max_id + 1),
        })
    }

    /// Read back the current value of pragma `name` on this store's
    /// connection.
    ///
    /// The value is rendered the way SQLite returns it: text verbatim
    /// (e.g. `"wal"`), numbers as decimal strings (e.g. `synchronous` is
    /// `"2"` for `FULL`, `temp_store` is `"2"` for `MEMORY`). Intended for
    /// tests and diagnostics.
    ///
    /// # Errors
    /// Returns [`PragmaError`] for an invalid name or a failed read.
    pub fn pragma(&self, name: &str) -> Result<String, PragmaError> {
        validate_pragma_name(name)?;
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let value: rusqlite::types::Value =
            conn.query_row(&format!("PRAGMA {name}"), [], |row| row.get(0))?;
        Ok(match value {
            rusqlite::types::Value::Null => "null".to_string(),
            rusqlite::types::Value::Integer(i) => i.to_string(),
            rusqlite::types::Value::Real(f) => f.to_string(),
            rusqlite::types::Value::Text(s) => s,
            rusqlite::types::Value::Blob(b) => format!("<{} bytes>", b.len()),
        })
    }

    /// Create an in-memory SQLite store for testing.
    pub fn in_memory() -> Result<Self, rusqlite::Error> {
        let conn = Connection::open_in_memory()?;
        conn.execute_batch(SCHEMA)?;
        Ok(Self {
            conn: Mutex::new(conn),
            next_id: std::sync::atomic::AtomicU64::new(1),
        })
    }

    /// Store an event and return its assigned id.
    ///
    /// The INSERT is fetched from the connection's prepared-statement
    /// cache, so repeated publishes do not recompile it.
    pub fn store(&self, topic: &str, payload: &[u8]) -> Result<u64, rusqlite::Error> {
        let id = self
            .next_id
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.prepare_cached(
            "INSERT INTO events (id, topic, payload, timestamp_ms) VALUES (?1, ?2, ?3, ?4)",
        )?
        .execute(params![id, topic, payload, now_ms])?;
        Ok(id)
    }

    /// Retrieve events for a topic with a timestamp at or after `since_ms`.
    pub fn get_events(
        &self,
        topic: &str,
        since_ms: u64,
    ) -> Result<Vec<PersistedEvent>, rusqlite::Error> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let mut stmt = conn.prepare_cached(
            "SELECT id, topic, payload, timestamp_ms FROM events WHERE topic = ?1 AND timestamp_ms >= ?2 ORDER BY timestamp_ms"
        )?;
        let rows = stmt.query_map(params![topic, since_ms], |row| {
            Ok(PersistedEvent {
                id: row.get(0)?,
                topic: row.get(1)?,
                payload: row.get(2)?,
                timestamp_ms: row.get(3)?,
            })
        })?;
        rows.collect::<Result<Vec<_>, _>>()
    }

    /// Get the most recent event for a topic, if any.
    /// Load every stored event with `timestamp_ms >= since_ms`.
    ///
    /// Unlike [`Self::get_events`] this has no topic filter, which the
    /// `EventStore` adapter needs for wildcard/pattern replay.
    pub fn get_all_events(&self, since_ms: u64) -> Result<Vec<PersistedEvent>, rusqlite::Error> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let mut stmt = conn.prepare_cached(
            "SELECT id, topic, payload, timestamp_ms FROM events WHERE timestamp_ms >= ?1 ORDER BY timestamp_ms"
        )?;
        let rows = stmt.query_map(params![since_ms], |row| {
            Ok(PersistedEvent {
                id: row.get(0)?,
                topic: row.get(1)?,
                payload: row.get(2)?,
                timestamp_ms: row.get(3)?,
            })
        })?;
        rows.collect::<Result<Vec<_>, _>>()
    }

    /// Fetch the most recent event for `topic`, if any.
    ///
    /// # Errors
    /// Propagates `rusqlite` query failures.
    pub fn get_latest(&self, topic: &str) -> Result<Option<PersistedEvent>, rusqlite::Error> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let mut stmt = conn.prepare_cached(
            "SELECT id, topic, payload, timestamp_ms FROM events WHERE topic = ?1 ORDER BY timestamp_ms DESC, id DESC LIMIT 1",
        )?;
        let result = stmt.query_row(params![topic], |row| {
            Ok(PersistedEvent {
                id: row.get(0)?,
                topic: row.get(1)?,
                payload: row.get(2)?,
                timestamp_ms: row.get(3)?,
            })
        });
        match result {
            Ok(event) => Ok(Some(event)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Delete events older than `before_ms`. Returns the number of deleted rows.
    pub fn cleanup(&self, before_ms: u64) -> Result<u64, rusqlite::Error> {
        let conn = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        let deleted = conn
            .prepare_cached("DELETE FROM events WHERE timestamp_ms < ?1")?
            .execute(params![before_ms])?;
        Ok(deleted as u64)
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    #[test]
    fn store_and_retrieve() {
        let store = SqliteStore::in_memory().unwrap();
        let id = store.store("orders.created", b"order-1").unwrap();
        assert_eq!(id, 1);
        let events = store.get_events("orders.created", 0).unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].payload, b"order-1");
    }

    #[test]
    fn topic_filtering() {
        let store = SqliteStore::in_memory().unwrap();
        store.store("a", b"1").unwrap();
        store.store("b", b"2").unwrap();
        store.store("a", b"3").unwrap();
        let a_events = store.get_events("a", 0).unwrap();
        assert_eq!(a_events.len(), 2);
        let b_events = store.get_events("b", 0).unwrap();
        assert_eq!(b_events.len(), 1);
    }

    #[test]
    fn timestamp_filtering() {
        let store = SqliteStore::in_memory().unwrap();
        store.store("t", b"1").unwrap();
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        let events = store.get_events("t", now_ms + 1_000_000).unwrap();
        assert!(events.is_empty());
    }

    #[test]
    fn get_latest() {
        let store = SqliteStore::in_memory().unwrap();
        store.store("topic", b"first").unwrap();
        store.store("topic", b"second").unwrap();
        let latest = store.get_latest("topic").unwrap().unwrap();
        assert_eq!(latest.payload, b"second");
    }

    #[test]
    fn get_latest_empty() {
        let store = SqliteStore::in_memory().unwrap();
        assert!(store.get_latest("nope").unwrap().is_none());
    }

    #[test]
    fn cleanup_removes_old() {
        let store = SqliteStore::in_memory().unwrap();
        store.store("t", b"a").unwrap();
        let deleted = store.cleanup(i64::MAX as u64).unwrap();
        assert_eq!(deleted, 1);
        assert!(store.get_events("t", 0).unwrap().is_empty());
    }

    #[test]
    fn id_sequencing_across_reopen() {
        let dir = std::env::temp_dir().join("eventbus_test_reopen");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("test.db");

        {
            let store = SqliteStore::new(&db_path).unwrap();
            store.store("t", b"1").unwrap();
            store.store("t", b"2").unwrap();
        }

        {
            let store = SqliteStore::new(&db_path).unwrap();
            let id = store.store("t", b"3").unwrap();
            assert_eq!(id, 3);
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn schema_has_composite_topic_timestamp_index() {
        let store = SqliteStore::in_memory().unwrap();
        let conn = store.conn.lock().unwrap();
        let indexes: Vec<String> = conn
            .prepare("PRAGMA index_list(events)")
            .unwrap()
            .query_map([], |row| row.get(1))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert!(
            indexes.iter().any(|name| name == "idx_topic_ts"),
            "indexes: {indexes:?}"
        );
        let columns: Vec<String> = conn
            .prepare("PRAGMA index_info(idx_topic_ts)")
            .unwrap()
            .query_map([], |row| row.get(2))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(columns, ["topic", "timestamp_ms"]);
    }
}
