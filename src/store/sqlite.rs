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
