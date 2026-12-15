//! Round-trip and connection-tuning tests for the SQLite `EventStore`
//! adapter.

#![allow(clippy::unwrap_used)]

use serde::{Deserialize, Serialize};
use typed_eventbus::{EventStore, SqliteEventStore};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Payload {
    message: String,
}

#[tokio::test]
async fn append_and_replay_roundtrip() {
    let store = SqliteEventStore::<Payload>::in_memory().unwrap();
    let envelope = typed_eventbus::EventEnvelope::new(
        "deploy.success",
        Payload {
            message: "hello durable".to_string(),
        },
    );
    store.append(&envelope).await.unwrap();

    let all = store.load_all().await.unwrap();
    eprintln!("DEBUG load_all len: {}", all.len());
    assert_eq!(all.len(), 1);
    assert_eq!(all[0].topic.as_ref(), "deploy.success");
    assert_eq!(all[0].payload.message, "hello durable");

    let by_topic = store.load_by_topic("deploy.*").await.unwrap();
    assert_eq!(by_topic.len(), 1);
    let none = store.load_by_topic("backup.*").await.unwrap();
    assert!(none.is_empty());
}

#[test]
fn pragmas_are_applied_on_open() {
    let dir = tempfile::tempdir().unwrap();
    let store = SqliteEventStore::<Payload>::open_with_pragmas(
        dir.path().join("events.db"),
        &[
            ("journal_mode", "WAL"),
            ("synchronous", "FULL"),
            ("cache_size", "-65536"),
            ("mmap_size", "268435456"),
            ("temp_store", "MEMORY"),
            ("busy_timeout", "5000"),
        ],
    )
    .unwrap();

    assert_eq!(store.pragma("journal_mode").unwrap(), "wal");
    assert_eq!(store.pragma("synchronous").unwrap(), "2"); // FULL
    assert_eq!(store.pragma("cache_size").unwrap(), "-65536");
    assert_eq!(store.pragma("mmap_size").unwrap(), "268435456");
    assert_eq!(store.pragma("temp_store").unwrap(), "2"); // MEMORY
    assert_eq!(store.pragma("busy_timeout").unwrap(), "5000");
}

#[test]
fn invalid_pragma_names_and_values_are_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("events.db");

    // Names are identifiers: no spaces, uppercase, punctuation or SQL.
    for bad in [
        "",
        "Journal_Mode",
        "journal mode",
        "journal_mode; DROP TABLE events",
        "journal_mode--",
        "journal_mode'",
    ] {
        assert!(
            SqliteEventStore::<Payload>::open_with_pragmas(&path, &[(bad, "WAL")]).is_err(),
            "name {bad:?} must be rejected"
        );
    }

    // Values are [A-Za-z0-9_-]+: no quotes, semicolons or parentheses.
    for bad in ["", "WAL; DROP TABLE events", "WAL'", "WAL\"", "WAL)"] {
        assert!(
            SqliteEventStore::<Payload>::open_with_pragmas(&path, &[("journal_mode", bad)])
                .is_err(),
            "value {bad:?} must be rejected"
        );
    }

    // The readback path validates the same way.
    let store =
        SqliteEventStore::<Payload>::open_with_pragmas(&path, &[("journal_mode", "WAL")]).unwrap();
    assert!(store.pragma("journal_mode; DROP TABLE events").is_err());
}

#[test]
fn defaults_unchanged_without_pragmas() {
    let dir = tempfile::tempdir().unwrap();
    let plain = SqliteEventStore::<Payload>::new(dir.path().join("plain.db")).unwrap();
    let empty =
        SqliteEventStore::<Payload>::open_with_pragmas(dir.path().join("empty.db"), &[]).unwrap();

    // An empty pragma list is exactly `new`: same connection defaults.
    for name in [
        "journal_mode",
        "synchronous",
        "cache_size",
        "mmap_size",
        "temp_store",
        "busy_timeout",
    ] {
        assert_eq!(
            plain.pragma(name).unwrap(),
            empty.pragma(name).unwrap(),
            "{name}"
        );
    }

    // No tuning leaks into the default open.
    assert_eq!(plain.pragma("journal_mode").unwrap(), "delete");
    assert_eq!(plain.pragma("mmap_size").unwrap(), "0");
    assert_eq!(plain.pragma("cache_size").unwrap(), "-2000");
}
