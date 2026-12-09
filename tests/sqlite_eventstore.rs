//! Round-trip test for the SQLite `EventStore` adapter.

use serde::{Deserialize, Serialize};
use typed_eventbus::{EventStore, SqliteEventStore};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Payload {
    message: String,
}

#[tokio::test]
async fn append_and_replay_roundtrip() {
    #![allow(clippy::unwrap_used)]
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
