# PATTERN_ADOPTION

Pattern relationships for eventbus (typed-eventbus), per
`references/adoption-format.md` in pattern-standards.

| Pattern | Status | Evidence |
|---|---|---|
| T11 | adopted | src/bus.rs:74-80 (every spawned handler task is awaited before publish returns) |
| T32 | n/a | src/persistent_bus.rs:40-41 (store append then in-process fan-out; the store is the only system of record) |
| T33 | refused | R6 (no in-bus delivery retries; replay dedup is the consumer contract by monotonic id, THREAT-MODEL.md:23, src/persistence.rs:41-44) |
| P53 | n/a | src/bus.rs:74-80 (callbacks are infallible closures awaited inline; no delivery-failure surface to quarantine) |
| P67 | adopted | fuzz/fuzz_targets/fuzz_envelope.rs (hostile envelope bytes: decode, round-trip, topic_matches stays total) |
