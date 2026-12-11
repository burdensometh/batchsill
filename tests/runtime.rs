use std::fs;
use std::path::PathBuf;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use batchsill::batching::{Config, Failure, Lookup, Outcome, Runtime, Submission};
use batchsill::catalog::Range;
use batchsill::model::{Operation, Proposal, Ticket, Tier};
use batchsill::ops::Fault;

struct Store(PathBuf);

impl Store {
    fn new(label: &str) -> Self {
        let time = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        Self(std::env::temp_dir().join(format!("batchsill-{label}-{}-{time}", std::process::id())))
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

fn await_outcome(request: Submission) -> Outcome {
    match request {
        Submission::Pending(request) => request.wait(),
        Submission::Known(outcome) => outcome,
    }
}

#[test]
fn complete_group_is_shared_and_replayed_after_reopen() {
    let store = Store::new("replay");
    let mut config = Config::default();
    config.policy.group_items = 2;
    config.policy.ordinary_wait_ms = 2_000;
    config.policy.rush_wait_ms = 2_000;
    let runtime = Runtime::open(&store.0, config).unwrap();
    let engine = runtime.engine();
    let first = proposal(
        "a",
        Tier::Ordinary,
        vec![put(b"A", b"one"), put(b"B", b"two")],
    );
    let request_a = engine.submit(first.clone());
    let request_b = engine.submit(proposal("b", Tier::Rush, vec![put(b"C", b"three")]));

    let Outcome::Committed {
        receipt: a,
        replay: false,
    } = await_outcome(request_a)
    else {
        panic!("first transaction did not commit");
    };
    let Outcome::Committed {
        receipt: b,
        replay: false,
    } = await_outcome(request_b)
    else {
        panic!("second transaction did not commit");
    };
    assert_eq!((a.sequence, b.sequence), (1, 2));
    assert_eq!((a.group, b.group, a.watermark, b.watermark), (1, 1, 2, 2));
    assert_eq!(engine.monitor().snapshot().sync_calls, 1);
    assert!(Runtime::open(&store.0, config).is_err());
    runtime.close().unwrap();

    let reopened = Runtime::open(&store.0, config).unwrap();
    let engine = reopened.engine();
    assert_eq!(
        engine.catalog().view().get(b"B").unwrap().bytes.as_ref(),
        b"two"
    );
    assert_eq!(
        await_outcome(engine.submit(first)),
        Outcome::Committed {
            receipt: a,
            replay: true
        },
    );
    let conflict = proposal("a", Tier::Rush, vec![put(b"A", b"other")]);
    assert!(matches!(
        await_outcome(engine.submit(conflict)),
        Outcome::Failed {
            reason: Failure::Conflict,
            ..
        }
    ));
    assert!(matches!(
        engine.record(&Ticket::new("b").unwrap()),
        Lookup::Committed(_)
    ));
    assert_eq!(engine.monitor().snapshot().sync_calls, 0);
    reopened.close().unwrap();
}

#[test]
fn pinned_reader_keeps_values_deletes_and_page_watermark() {
    let store = Store::new("pin");
    let mut config = Config::default();
    config.pin_limit = 1;
    config.policy.group_items = 1;
    let runtime = Runtime::open(&store.0, config).unwrap();
    let engine = runtime.engine();
    let seed = proposal(
        "seed",
        Tier::Ordinary,
        vec![put(b"a", b"old"), put(b"w", b"keep")],
    );
    assert!(matches!(
        await_outcome(engine.submit(seed)),
        Outcome::Committed { .. }
    ));
    let pin = engine.catalog().pin().unwrap();
    assert!(engine.catalog().pin().is_err());
    let change = proposal(
        "change",
        Tier::Rush,
        vec![Operation::Delete { key: b"a".to_vec() }, put(b"z", b"new")],
    );
    assert!(matches!(
        await_outcome(engine.submit(change)),
        Outcome::Committed { .. }
    ));

    let range = Range::new(Some(b"a".to_vec()), None, None, 1).unwrap();
    let old_page = pin.page(&range);
    assert_eq!(old_page.watermark, 1);
    assert_eq!(old_page.entries[0].key.as_ref(), b"a");
    assert_eq!(old_page.after.as_deref(), Some(b"a".as_slice()));

    let latest = engine.catalog().view();
    let new_page = latest.page(&range);
    assert_eq!(new_page.watermark, 2);
    assert_eq!(new_page.entries[0].key.as_ref(), b"w");
    assert!(latest.get(b"a").is_none());
    assert_eq!(pin.get(b"a").unwrap().bytes.as_ref(), b"old");
    drop(pin);
    assert_eq!(engine.catalog().pin().unwrap().watermark(), 2);
    runtime.close().unwrap();
}

fn fault_config(store: &Store) -> Config {
    let mut config = Config::default();
    config.enable_faults = true;
    config.policy.group_items = 1;
    // Short rush window seals a group almost immediately; the long ordinary
    // window keeps admitted ordinary tickets queued until a fault arrives.
    config.policy.ordinary_wait_ms = 5_000;
    config.policy.rush_wait_ms = 10;
    let _ = store;
    config
}

fn expect_failed(outcome: Outcome, expected: Failure) {
    match outcome {
        Outcome::Failed { reason, .. } => assert_eq!(reason, expected),
        other => panic!("expected {expected:?}, got {other:?}"),
    }
}

/// Sync failure: the active frame is already on storage, so its ticket must be
/// verifiable after the in-process recovery; tickets never started can be
/// resubmitted; later commits survive a second reopen.
#[test]
fn sync_failure_recovers_in_process_and_distinguishes_tickets() {
    let store = Store::new("recover-sync");
    let mut config = fault_config(&store);
    // Short windows so the leading ordinary ticket seals its own group quickly
    // (group_items = 1), while the second ticket is still waiting behind it.
    config.policy.ordinary_wait_ms = 40;
    config.policy.rush_wait_ms = 10;
    let runtime = Runtime::open(&store.0, config).unwrap();
    let engine = runtime.engine();
    engine
        .faults()
        .arm(Fault::FailSync, Duration::ZERO)
        .unwrap();

    // Leading ticket: seals the first group once its short window elapses, and
    // its frame reaches storage before the injected sync failure.
    let doomed = proposal("sync-x", Tier::Ordinary, vec![put(b"X", b"maybe")]);
    let doomed_request = engine.submit(doomed.clone());

    // Admitted behind it with group_items = 1; the worker fails on group one
    // before ever selecting this one, so it must be rejected as ABORTED.
    let queued = proposal("queued-y", Tier::Ordinary, vec![put(b"Y", b"later")]);
    let queued_request = engine.submit(queued.clone());

    expect_failed(await_outcome(doomed_request), Failure::Unknown);
    expect_failed(await_outcome(queued_request), Failure::Aborted);

    // While degraded: admission is closed, reads and receipt lookups stay up.
    assert!(engine.is_degraded());
    expect_failed(
        await_outcome(engine.submit(proposal(
            "while-down",
            Tier::Ordinary,
            vec![put(b"Z", b"no")],
        ))),
        Failure::Closed,
    );
    assert!(matches!(
        engine.record(&Ticket::new("sync-x").unwrap()),
        Lookup::Indeterminate
    ));
    // The unstarted ticket is gone from the inflight set; while degraded the
    // catalog cannot distinguish it from an unknown ticket, so it reports
    // indeterminate here and absent again once admission reopens.
    assert!(matches!(
        engine.record(&Ticket::new("queued-y").unwrap()),
        Lookup::Indeterminate | Lookup::Absent
    ));
    let pinned = engine.catalog().pin().unwrap();
    assert_eq!(pinned.watermark(), 0);

    // Operator recovery on the same process and connection.
    let report = runtime.recover().unwrap();
    assert!(report.previous_failure.contains("synchronization failure"));
    assert!(!engine.is_degraded());
    assert_eq!(pinned.watermark(), 0, "pinned view remains fixed");
    drop(pinned);

    // Never written: after reopen it is simply absent and can be resubmitted.
    assert!(matches!(
        engine.record(&Ticket::new("queued-y").unwrap()),
        Lookup::Absent
    ));

    // The frame actually reached storage: the ticket is now verifiable.
    let Lookup::Committed(record) = engine.record(&Ticket::new("sync-x").unwrap()) else {
        panic!("durable unknown ticket must be verifiable after recovery");
    };
    assert_eq!(record.receipt.group, 1);
    assert_eq!(record.receipt.sequence, 1);
    // Re-submitting the same ticket with the original mutations is a replay.
    assert!(matches!(
        await_outcome(engine.submit(doomed)),
        Outcome::Committed { replay: true, .. }
    ));

    // Accepted but never written: resubmission commits anew.
    let Outcome::Committed { replay: false, .. } = await_outcome(engine.submit(queued)) else {
        panic!("unstarted ticket should commit on resubmission");
    };

    // New writes after recovery are durable and survive a full reopen.
    let fresh = proposal("fresh-z", Tier::Rush, vec![put(b"F", b"new")]);
    assert!(matches!(
        await_outcome(engine.submit(fresh)),
        Outcome::Committed { replay: false, .. }
    ));
    assert!(matches!(
        engine.record(&Ticket::new("fresh-z").unwrap()),
        Lookup::Committed(_)
    ));
    runtime.close().unwrap();

    let reopened = Runtime::open(&store.0, config).unwrap();
    let engine = reopened.engine();
    for ticket in ["sync-x", "queued-y", "fresh-z"] {
        assert!(
            matches!(
                engine.record(&Ticket::new(ticket).unwrap()),
                Lookup::Committed(_)
            ),
            "{ticket} missing after process reopen"
        );
    }
    assert_eq!(
        engine.catalog().view().get(b"F").unwrap().bytes.as_ref(),
        b"new"
    );
    reopened.close().unwrap();
}

/// Write failure before any frame byte: nothing reaches storage, so the active
/// ticket is unknown at failure time and absent after recovery, then commits on
/// resubmission. The incomplete tail is truncated inside the same descriptor.
#[test]
fn write_failure_leaves_no_frame_and_reopens_clean() {
    let store = Store::new("recover-write");
    let config = fault_config(&store);
    let runtime = Runtime::open(&store.0, config).unwrap();
    let engine = runtime.engine();
    engine
        .faults()
        .arm(Fault::FailWrite, Duration::ZERO)
        .unwrap();

    let lost = proposal("write-lost", Tier::Rush, vec![put(b"L", b"gone")]);
    expect_failed(await_outcome(engine.submit(lost.clone())), Failure::Unknown);
    assert!(engine.is_degraded());

    let report = runtime.recover().unwrap();
    assert!(report.previous_failure.contains("write failure"));
    assert_eq!(report.recovery.tail.discarded_bytes(), 0);
    assert!(matches!(
        engine.record(&Ticket::new("write-lost").unwrap()),
        Lookup::Absent
    ));

    let Outcome::Committed {
        receipt,
        replay: false,
    } = await_outcome(engine.submit(lost))
    else {
        panic!("unwritten ticket should commit on resubmission");
    };
    assert_eq!(receipt.group, 1);
    runtime.close().unwrap();

    let reopened = Runtime::open(&store.0, config).unwrap();
    assert!(matches!(
        reopened
            .engine()
            .record(&Ticket::new("write-lost").unwrap()),
        Lookup::Committed(_)
    ));
    reopened.close().unwrap();
}

/// Recovery while healthy is rejected, and a second recovery after a healthy
/// interval requires another failure.
#[test]
fn recover_requires_a_failed_writer() {
    let store = Store::new("recover-guard");
    let runtime = Runtime::open(&store.0, fault_config(&store)).unwrap();
    assert!(runtime.recover().is_err());

    let engine = runtime.engine();
    engine
        .faults()
        .arm(Fault::FailWrite, Duration::ZERO)
        .unwrap();
    expect_failed(
        await_outcome(engine.submit(proposal("g", Tier::Rush, vec![put(b"G", b"v")]))),
        Failure::Unknown,
    );
    assert!(runtime.recover().is_ok());
    assert!(runtime.recover().is_err());
    runtime.close().unwrap();
}
