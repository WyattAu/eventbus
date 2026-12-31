//! SQLite-backed [`EventStore`] adapter over the raw persistence store.
//!
//! Envelopes are serialized as JSON bytes (id, metadata and payload ride
//! together); the raw columns keep topic and timestamp for indexed reads.
//! Synchronous `rusqlite` calls are wrapped in `spawn_blocking`.

use std::marker::PhantomData;
use std::sync::Arc;

use async_trait::async_trait;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::envelope::EventEnvelope;
use crate::persistence::SqliteStore;
use crate::store::EventStore;
use crate::{EventBusError, Result};

/// Wire format: the full envelope, persisted as the raw payload bytes.
#[derive(Debug, Serialize, Deserialize)]
struct EnvelopeBytes<T> {
    id: uuid::Uuid,
    metadata: crate::envelope::EventMetadata,
    payload: T,
}

/// SQLite-backed event store for any JSON-serializable payload.
pub struct SqliteEventStore<T> {
    inner: Arc<SqliteStore>,
    marker: PhantomData<fn() -> T>,
}

impl<T> std::fmt::Debug for SqliteEventStore<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqliteEventStore").finish_non_exhaustive()
    }
}

impl<T> SqliteEventStore<T>
where
    T: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    /// Open or create the SQLite database at `path`.
    ///
    /// # Errors
    /// Propagates `rusqlite` open/migration failures.
    pub fn new(path: impl AsRef<std::path::Path>) -> Result<Self> {
        let inner = SqliteStore::new(path)
            .map_err(|e| EventBusError::Serialization(e.to_string().into()))?;
        Ok(Self {
            inner: Arc::new(inner),
            marker: PhantomData,
        })
    }

    /// Open or create the SQLite database at `path`, applying connection
    /// `pragmas` (name, value pairs) in order before the store is used.
    ///
    /// Pragma names must match `[a-z_]+` and values `[A-Za-z0-9_-]+`;
    /// anything else is rejected so a pragma can never inject SQL.
    /// Per-connection settings (`synchronous`, `cache_size`, `mmap_size`,
    /// `temp_store`, `busy_timeout`) affect only this store's connection;
    /// `journal_mode` is stored in the database file and persists.
    ///
    /// # Errors
    /// Returns [`EventBusError::Store`] when a pragma is invalid or
    /// rejected, or the database cannot be opened.
    pub fn open_with_pragmas(
        path: impl AsRef<std::path::Path>,
        pragmas: &[(&str, &str)],
    ) -> Result<Self> {
        let inner = SqliteStore::open_with_pragmas(path, pragmas)
            .map_err(|e| EventBusError::Store(e.to_string().into()))?;
        Ok(Self {
            inner: Arc::new(inner),
            marker: PhantomData,
        })
    }

    /// Read back the current value of pragma `name` on this store's
    /// connection (see [`SqliteStore::pragma`] for the rendering).
    ///
    /// # Errors
    /// Returns [`EventBusError::Store`] for an invalid name or a failed read.
    pub fn pragma(&self, name: &str) -> Result<String> {
        self.inner
            .pragma(name)
            .map_err(|e| EventBusError::Store(e.to_string().into()))
    }

    /// In-memory SQLite (handy for tests).
    ///
    /// # Errors
    /// Propagates `rusqlite` initialization failures.
    pub fn in_memory() -> Result<Self> {
        let inner = SqliteStore::in_memory()
            .map_err(|e| EventBusError::Serialization(e.to_string().into()))?;
        Ok(Self {
            inner: Arc::new(inner),
            marker: PhantomData,
        })
    }

    fn encode(envelope: &EventEnvelope<T>) -> Result<Vec<u8>> {
        serde_json::to_vec(&EnvelopeBytes {
            id: envelope.id,
            metadata: envelope.metadata.clone(),
            payload: envelope.payload.clone(),
        })
        .map_err(|e| EventBusError::Serialization(e.to_string().into()))
    }

    fn decode(raw: &[u8], topic: &str, timestamp_ms: u64) -> Result<EventEnvelope<T>> {
        let bytes: EnvelopeBytes<T> = serde_json::from_slice(raw)
            .map_err(|e| EventBusError::Serialization(e.to_string().into()))?;
        Ok(EventEnvelope {
            id: bytes.id,
            topic: std::sync::Arc::from(topic),
            payload: bytes.payload,
            timestamp: i64::try_from(timestamp_ms).unwrap_or(i64::MAX),
            metadata: bytes.metadata,
        })
    }
}

#[async_trait]
impl<T> EventStore<T> for SqliteEventStore<T>
where
    T: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    async fn append(&self, envelope: &EventEnvelope<T>) -> Result<()> {
        let inner = Arc::clone(&self.inner);
        let bytes = Self::encode(envelope)?;
        let topic = envelope.topic.to_string();
        tokio::task::spawn_blocking(move || inner.store(&topic, &bytes))
            .await
            .map_err(|e| EventBusError::Serialization(e.to_string().into()))?
            .map_err(|e| EventBusError::Serialization(e.to_string().into()))?;
        Ok(())
    }

    async fn load_since(&self, since: i64) -> Result<Vec<EventEnvelope<T>>> {
        let inner = Arc::clone(&self.inner);
        let since = u64::try_from(since.max(0)).unwrap_or(0);
        let rows = tokio::task::spawn_blocking(move || inner.get_all_events(since))
            .await
            .map_err(|e| EventBusError::Serialization(e.to_string().into()))?
            .map_err(|e| EventBusError::Serialization(e.to_string().into()))?;
        rows.iter()
            .map(|r| Self::decode(&r.payload, &r.topic, r.timestamp_ms))
            .collect()
    }

    async fn load_by_topic(&self, topic_pattern: &str) -> Result<Vec<EventEnvelope<T>>> {
        let inner = Arc::clone(&self.inner);
        let pattern = topic_pattern.to_string();
        let rows = tokio::task::spawn_blocking(move || inner.get_all_events(0))
            .await
            .map_err(|e| EventBusError::Serialization(e.to_string().into()))?
            .map_err(|e| EventBusError::Serialization(e.to_string().into()))?;
        let matched: Vec<_> = rows
            .iter()
            .filter(|r| crate::subscription::topic_matches(&pattern, &r.topic))
            .collect();
        matched
            .iter()
            .map(|r| Self::decode(&r.payload, &r.topic, r.timestamp_ms))
            .collect()
    }

    async fn load_all(&self) -> Result<Vec<EventEnvelope<T>>> {
        let inner = Arc::clone(&self.inner);
        let rows = tokio::task::spawn_blocking(move || inner.get_all_events(0))
            .await
            .map_err(|e| EventBusError::Serialization(e.to_string().into()))?
            .map_err(|e| EventBusError::Serialization(e.to_string().into()))?;
        rows.iter()
            .map(|r| Self::decode(&r.payload, &r.topic, r.timestamp_ms))
            .collect()
    }
}

impl<T> SqliteEventStore<T>
where
    T: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
{
    /// Delete events with `timestamp_ms < before_ms`. Returns the number
    /// of deleted rows.
    ///
    /// Retention primitive (SIGNAL-STANDARD SIG-9): the bus is a
    /// delivery and replay surface, not the archive. The `idx_timestamp`
    /// index exists for exactly this scan.
    ///
    /// # Errors
    /// Propagates `rusqlite` deletion failures.
    pub fn cleanup(&self, before_ms: u64) -> Result<u64> {
        self.inner
            .cleanup(before_ms)
            .map_err(|e| EventBusError::Store(e.to_string().into()))
    }
}

#[cfg(test)]
mod sqlite_store_tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]
    use super::*;
    use crate::envelope::EventMetadata;
    use serde_json::json;

    #[test]
    fn cleanup_deletes_only_before_cutoff() {
        let store = SqliteEventStore::<serde_json::Value>::in_memory().expect("store");
        let now: i64 = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_millis() as i64;
        // NOTE: the sqlite store stamps rows with wall-clock time on
        // append (envelope timestamps are routing metadata, not the row
        // clock), so cutoff semantics are exercised with real-time
        // boundaries: all rows are fresh at test time.
        for i in 0..3 {
            let env = EventEnvelope {
                id: uuid::Uuid::new_v4(),
                topic: std::sync::Arc::from("data.x.y"),
                payload: json!({ "i": i }),
                timestamp: now,
                metadata: EventMetadata::new(),
            };
            tokio::runtime::Runtime::new()
                .expect("rt")
                .block_on(store.append(&env))
                .expect("append");
        }
        // cutoff one minute in the past: fresh events survive
        let pruned = store.cleanup((now - 60_000) as u64).expect("cleanup");
        assert_eq!(pruned, 0, "fresh events must survive a past cutoff");
        // cutoff one minute in the future: everything is expired
        let pruned = store.cleanup((now + 60_000) as u64).expect("cleanup");
        assert_eq!(pruned, 3);
        let remaining = tokio::runtime::Runtime::new()
            .expect("rt")
            .block_on(store.load_all());
        let remaining = remaining.expect("load");
        assert!(remaining.is_empty());
        // idempotent: pruning the same cutoff again deletes nothing
        let pruned = store.cleanup((now + 60_000) as u64).expect("cleanup");
        assert_eq!(pruned, 0);
    }
}
