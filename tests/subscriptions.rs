use std::fs;

use batchsill::batching::{Config, Outcome, Runtime, Submission};
use batchsill::model::{Operation, Proposal, Ticket, Tier};

struct Store(std::path::PathBuf);

impl Store {
    fn new(label: &str) -> Self {
        let time = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        Self(std::env::temp_dir().join(format!(
            "batchsill-sub-{label}-{}-{time}",
            std::process::id()
        )))
    }
}

impl Drop for Store {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn proposal(ticket: &str, tier: Tier, operations: Vec<Operation>) -> Proposal {
    Proposal::new(Ticket::new(ticket).unwrap(), tier, operations).unwrap()
}

fn put(key: &[u8], value: &[u8]) -> Operation {
    Operation::Put {
        key: key.to_vec(),
        value: value.to_vec(),
    }
}

fn delete(key: &[u8]) -> Operation {
    Operation::Delete {
        key: key.to_vec(),
    }
}

fn commit(engine: &batchsill::batching::Engine, proposal: Proposal) {
    let request = engine.submit(proposal);
    match request {
        Submission::Pending(pending) => {
            assert!(matches!(pending.wait(), Outcome::Committed { .. }))
        }
        Submission::Known(Outcome::Committed { .. }) => {}
        Submission::Known(other) => panic!("commit failed: {other:?}"),
    }
}

fn test_config() -> Config {
    let mut config = Config::default();
    config.policy.group_items = 1;
    config.policy.ordinary_wait_ms = 50;
    config.policy.rush_wait_ms = 2;
    config
}

#[test]
fn pull_returns_only_published_groups_in_order() {
    let store = Store::new("pull");
    let runtime = Runtime::open(&store.0, test_config()).unwrap();
    let engine = runtime.engine();
    let name = Ticket::new("downstream-a").unwrap();

    assert_eq!(engine.subscribe(&name).unwrap(), 0);
    assert!(engine.pull_subscription(&name, 16).unwrap().is_empty());

    commit(
        &engine,
        proposal("t1", Tier::Ordinary, vec![put(b"k1", b"v1")]),
    );
    commit(
        &engine,
        proposal("t2", Tier::Rush, vec![delete(b"k1"), put(b"k2", b"v2")]),
    );

    let pulled = engine.pull_subscription(&name, 16).unwrap();
    assert_eq!(pulled.len(), 2);
    assert_eq!(pulled[0].group.number(), 1);
    assert_eq!(pulled[0].group.first(), 1);
    assert_eq!(pulled[0].group.watermark(), 1);
    assert_eq!(pulled[1].group.number(), 2);
    assert_eq!(pulled[1].group.first(), 2);

    // The first group carries the original put.
    let ops = &pulled[0].group.entries()[0].proposal;
    assert_eq!(ops.operations(), &[put(b"k1", b"v1")]);
    // The second group carries the original delete and put, in order.
    let ops = &pulled[1].group.entries()[0].proposal;
    assert_eq!(ops.operations(), &[delete(b"k1"), put(b"k2", b"v2")]);

    // Without an acknowledgement the same groups redeliver (at-least-once);
    // after acknowledging group 2 nothing beyond the published head remains.
    let redelivered = engine.pull_subscription(&name, 16).unwrap();
    assert_eq!(redelivered.len(), 2);
    assert_eq!(redelivered[0].group.number(), 1);
    engine.acknowledge(&name, 1).unwrap();
    engine.acknowledge(&name, 2).unwrap();
    assert!(engine.pull_subscription(&name, 16).unwrap().is_empty());
    runtime.close().unwrap();
}

#[test]
fn ack_advances_cursor_and_resumes_after_restart() {
    let store = Store::new("ack");
    let runtime = Runtime::open(&store.0, test_config()).unwrap();
    let engine = runtime.engine();
    let name = Ticket::new("downstream-b").unwrap();
    engine.subscribe(&name).unwrap();

    for index in 1..=4 {
        commit(
            &engine,
            proposal(
                &format!("t{index}"),
                Tier::Ordinary,
                vec![put(format!("k{index}").as_bytes(), b"v")],
            ),
        );
    }
    let pulled = engine.pull_subscription(&name, 2).unwrap();
    assert_eq!(pulled.len(), 2);
    engine.acknowledge(&name, 1).unwrap();
    engine.acknowledge(&name, 2).unwrap();

    // Stale and future acknowledgements are rejected.
    assert!(engine.acknowledge(&name, 2).is_err());
    assert!(engine.acknowledge(&name, 99).is_err());

    let resumed = engine.pull_subscription(&name, 16).unwrap();
    assert_eq!(resumed.len(), 2);
    assert_eq!(resumed[0].group.number(), 3);
    runtime.close().unwrap();

    // The cursor file must survive a process reopen.
    let reopened = Runtime::open(&store.0, test_config()).unwrap();
    let engine = reopened.engine();
    assert_eq!(engine.subscribe(&name).unwrap(), 2);
    let pulled = engine.pull_subscription(&name, 16).unwrap();
    assert_eq!(pulled.len(), 2);
    assert_eq!(pulled[0].group.number(), 3);
    assert_eq!(pulled[1].group.number(), 4);
    engine.acknowledge(&name, 4).unwrap();
    assert_eq!(engine.subscribe(&name).unwrap(), 4);
    reopened.close().unwrap();

    let raw = fs::read_to_string(store.0.join("subscriptions").join("downstream-b")).unwrap();
    assert_eq!(raw.trim(), "4");
}

#[test]
fn unknown_subscription_cannot_pull_or_ack() {
    let store = Store::new("unknown");
    let runtime = Runtime::open(&store.0, test_config()).unwrap();
    let engine = runtime.engine();
    let name = Ticket::new("ghost").unwrap();

    assert!(engine.pull_subscription(&name, 16).is_err());
    assert!(engine.acknowledge(&name, 1).is_err());

    // A second subscribe is idempotent and keeps the durable cursor.
    engine.subscribe(&name).unwrap();
    commit(
        &engine,
        proposal("t1", Tier::Ordinary, vec![put(b"k", b"v")]),
    );
    engine.acknowledge(&name, 1).unwrap();
    assert_eq!(engine.subscribe(&name).unwrap(), 1);
    runtime.close().unwrap();
}

#[test]
fn slow_subscription_never_blocks_writes() {
    let store = Store::new("slow");
    let runtime = Runtime::open(&store.0, test_config()).unwrap();
    let engine = runtime.engine();
    let slow = Ticket::new("slow").unwrap();
    let fast = Ticket::new("fast").unwrap();
    engine.subscribe(&slow).unwrap();
    engine.subscribe(&fast).unwrap();

    for index in 1..=12 {
        commit(
            &engine,
            proposal(
                &format!("w{index}"),
                Tier::Ordinary,
                vec![put(format!("key{index}").as_bytes(), b"data")],
            ),
        );
    }

    // The slow consumer has never pulled; the fast one can still drain fully.
    let mut seen = Vec::new();
    loop {
        let batch = engine.pull_subscription(&fast, 4).unwrap();
        if batch.is_empty() {
            break;
        }
        for record in batch {
            seen.push(record.group.number());
            engine.acknowledge(&fast, record.group.number()).unwrap();
        }
    }
    assert_eq!(seen, (1..=12).collect::<Vec<_>>());

    // The slow consumer still sees every group from the beginning.
    let backlog = engine.pull_subscription(&slow, 128).unwrap();
    assert_eq!(backlog.len(), 12);
    assert_eq!(backlog[0].group.number(), 1);
    assert_eq!(backlog[11].group.number(), 12);

    let report = engine.subscription_report();
    let slow_info = report
        .iter()
        .find(|info| info.name == slow)
        .expect("slow subscription reported");
    assert_eq!(slow_info.cursor, 0);
    assert_eq!(slow_info.lag, 12);
    runtime.close().unwrap();
}

#[test]
fn durable_but_unpublished_group_is_not_streamed() {
    let store = Store::new("unpublished");
    let mut config = test_config();
    config.enable_faults = true;
    let runtime = Runtime::open(&store.0, config).unwrap();
    let engine = runtime.engine();
    let name = Ticket::new("reader").unwrap();
    engine.subscribe(&name).unwrap();

    // Hold the worker after the frame is synced but before publication.
    let gate = engine
        .faults()
        .arm(batchsill::ops::Fault::AfterSync, std::time::Duration::from_secs(2))
        .unwrap();

    let pending = engine.submit(proposal(
        "held",
        Tier::Ordinary,
        vec![put(b"k", b"v")],
    ));
    // Wait until the fault marker shows the group paused after sync.
    loop {
        if let (_, Some(marker)) = engine.faults().observed() {
            if marker.offset > 0 {
                break;
            }
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }

    // The frame reached storage but was never published: no group may stream.
    assert!(engine.pull_subscription(&name, 16).unwrap().is_empty());
    engine.faults().release(gate.generation).unwrap();

    match pending {
        Submission::Pending(pending) => {
            assert!(matches!(pending.wait(), Outcome::Committed { .. }))
        }
        Submission::Known(Outcome::Committed { .. }) => {}
        Submission::Known(other) => panic!("commit failed: {other:?}"),
    }

    // After publication the same group becomes available exactly once.
    let pulled = engine.pull_subscription(&name, 16).unwrap();
    assert_eq!(pulled.len(), 1);
    assert_eq!(pulled[0].group.number(), 1);
    runtime.close().unwrap();
}

#[test]
fn pull_caps_batch_size_and_sequential_acks_recover() {
    let store = Store::new("cap");
    let runtime = Runtime::open(&store.0, test_config()).unwrap();
    let engine = runtime.engine();
    let name = Ticket::new("capped").unwrap();
    engine.subscribe(&name).unwrap();

    for index in 1..=5 {
        commit(
            &engine,
            proposal(
                &format!("c{index}"),
                Tier::Ordinary,
                vec![put(format!("k{index}").as_bytes(), b"v")],
            ),
        );
    }

    // The pull limit is honored even when more groups are published.
    let first = engine.pull_subscription(&name, 2).unwrap();
    assert_eq!(first.len(), 2);
    assert_eq!(first[0].group.number(), 1);
    assert_eq!(first[1].group.number(), 2);

    // A zero limit is rejected.
    assert!(engine.pull_subscription(&name, 0).is_err());

    // Acknowledging one group at a time walks the cursor forward; each pull
    // then resumes immediately after the durable cursor.
    engine.acknowledge(&name, 1).unwrap();
    engine.acknowledge(&name, 2).unwrap();
    let next = engine.pull_subscription(&name, 2).unwrap();
    assert_eq!(next.len(), 2);
    assert_eq!(next[0].group.number(), 3);
    engine.acknowledge(&name, 3).unwrap();
    engine.acknowledge(&name, 4).unwrap();
    let last = engine.pull_subscription(&name, 2).unwrap();
    assert_eq!(last.len(), 1);
    assert_eq!(last[0].group.number(), 5);
    engine.acknowledge(&name, 5).unwrap();
    assert!(engine.pull_subscription(&name, 2).unwrap().is_empty());

    // Re-acknowledging an already durable group after a "restart" is rejected:
    // the stored cursor only moves forward.
    assert!(engine.acknowledge(&name, 5).is_err());
    runtime.close().unwrap();
}

#[test]
fn subscriptions_recover_alongside_the_journal_on_reopen() {
    let store = Store::new("reopen");
    let runtime = Runtime::open(&store.0, test_config()).unwrap();
    let engine = runtime.engine();
    let first = Ticket::new("first").unwrap();
    let second = Ticket::new("second").unwrap();
    engine.subscribe(&first).unwrap();
    engine.subscribe(&second).unwrap();

    commit(
        &engine,
        proposal("a", Tier::Ordinary, vec![put(b"a", b"1")]),
    );
    commit(
        &engine,
        proposal("b", Tier::Rush, vec![put(b"b", b"2")]),
    );
    engine.acknowledge(&first, 1).unwrap();
    runtime.close().unwrap();

    let reopened = Runtime::open(&store.0, test_config()).unwrap();
    let engine = reopened.engine();
    // Both cursors are reconstructed from disk, including the zero cursor.
    assert_eq!(engine.subscribe(&first).unwrap(), 1);
    assert_eq!(engine.subscribe(&second).unwrap(), 0);

    let first_pull = engine.pull_subscription(&first, 16).unwrap();
    assert_eq!(first_pull.len(), 1);
    assert_eq!(first_pull[0].group.number(), 2);
    let second_pull = engine.pull_subscription(&second, 16).unwrap();
    assert_eq!(second_pull.len(), 2);
    assert_eq!(second_pull[0].group.number(), 1);
    reopened.close().unwrap();
}
