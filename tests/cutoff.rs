use std::fs;
use std::path::PathBuf;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use batchsill::batching::{
    Config, CutoffOutcome, CutoffState, CutoffSubmission, Outcome, Runtime, Submission,
};
use batchsill::model::{Operation, Proposal, Ticket, Tier};

struct Store(PathBuf);

impl Store {
    fn new(label: &str) -> Self {
        let time = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        Self(std::env::temp_dir().join(format!(
            "batchsill-cutoff-{label}-{}-{time}",
            std::process::id()
        )))
    }

    fn wal_len(&self) -> u64 {
        fs::metadata(self.0.join("ledger.wal"))
            .unwrap()
            .len()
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

fn await_cutoff(request: CutoffSubmission) -> CutoffOutcome {
    match request {
        CutoffSubmission::Pending(wait) => wait.wait(),
        CutoffSubmission::Known(outcome) => outcome,
    }
}

fn long_window_config() -> Config {
    let mut config = Config::default();
    config.policy.group_items = 64;
    config.policy.ordinary_wait_ms = 5_000;
    config.policy.rush_wait_ms = 5_000;
    config
}

#[test]
fn empty_cutoff_completes_without_an_empty_write() {
    let store = Store::new("empty");
    let runtime = Runtime::open(&store.0, Config::default()).unwrap();
    let engine = runtime.engine();

    let begun = engine.cutoff_begin();
    assert_eq!(begun.id, 1);
    assert_eq!(begun.state, CutoffState::Completed);
    assert_eq!((begun.covered, begun.watermark, begun.group), (0, 0, 0));

    let outcome = await_cutoff(engine.cutoff());
    let receipt = outcome.receipt().clone();
    assert!(outcome.is_completed());
    assert_eq!(receipt.id, 2);
    assert_eq!(receipt.state, CutoffState::Completed);

    let snapshot = engine.queue_snapshot();
    assert_eq!(snapshot.cutoff_completed, 2);
    assert_eq!(snapshot.cutoff_waiting, 0);
    assert_eq!(snapshot.cutoff_failed, 0);
    assert_eq!(snapshot.cutoff_last, Some((2, CutoffState::Completed)));
    assert_eq!(engine.monitor().snapshot().sync_calls, 0);
    // Only the 16-byte WAL file header exists; no empty group frame was appended.
    assert_eq!(store.wal_len(), 16);

    runtime.close().unwrap();
}

#[test]
fn cutoff_forces_ordinary_tickets_to_flush_without_waiting_for_coalescing() {
    let store = Store::new("force");
    let runtime = Runtime::open(&store.0, long_window_config()).unwrap();
    let engine = runtime.engine();

    let request = engine.submit(proposal("ordinary-1", Tier::Ordinary, vec![put(b"K1", b"v1")]));

    let started = Instant::now();
    let outcome = engine.cutoff_wait();
    let elapsed = started.elapsed();
    let receipt = match outcome {
        CutoffOutcome::Completed(receipt) => receipt,
        CutoffOutcome::Failed(receipt) => panic!("cutoff failed: {:?}", receipt.error),
    };
    assert_eq!(receipt.state, CutoffState::Completed);
    assert_eq!(receipt.covered, 1);
    assert_eq!((receipt.watermark, receipt.group), (1, 1));
    // The ordinary window is 5 s; the cutoff must seal and sync immediately.
    assert!(
        elapsed < Duration::from_secs(4),
        "cutoff waited {elapsed:?} for the coalescing window"
    );

    let commit = await_outcome(request);
    let Outcome::Committed { receipt: ticket, replay } = commit else {
        panic!("ordinary ticket did not commit");
    };
    assert!(!replay);
    assert_eq!((ticket.sequence, ticket.group, ticket.watermark), (1, 1, 1));
    assert_eq!(engine.monitor().snapshot().sync_calls, 1);
    assert_eq!(
        engine.catalog().view().get(b"K1").unwrap().bytes.as_ref(),
        b"v1"
    );

    runtime.close().unwrap();
}

#[test]
fn cutoff_boundary_excludes_later_requests_and_second_cutoff_drains_them() {
    let store = Store::new("boundary");
    let runtime = Runtime::open(&store.0, long_window_config()).unwrap();
    let engine = runtime.engine();

    let before = engine.submit(proposal("before", Tier::Ordinary, vec![put(b"B", b"1")]));

    // Cutoff #1 boundary is exactly the `before` transaction.
    let first = await_cutoff(engine.cutoff());
    let first_receipt = match first {
        CutoffOutcome::Completed(receipt) => receipt,
        CutoffOutcome::Failed(receipt) => panic!("first cutoff failed: {:?}", receipt.error),
    };
    assert_eq!(first_receipt.covered, 1);
    assert_eq!((first_receipt.watermark, first_receipt.group), (1, 1));

    // Requests accepted after the cutoff keep being admitted. They must not be
    // part of cutoff #1's wait set.
    let after_one =
        engine.submit(proposal("after-1", Tier::Ordinary, vec![put(b"A1", b"2")]));
    let after_two =
        engine.submit(proposal("after-2", Tier::Rush, vec![put(b"A2", b"3")]));

    // Cutoff #2 covers both later transactions and forces their prompt flush.
    let second = engine.cutoff_wait();
    let second_receipt = match second {
        CutoffOutcome::Completed(receipt) => receipt,
        CutoffOutcome::Failed(receipt) => panic!("second cutoff failed: {:?}", receipt.error),
    };
    assert_eq!(second_receipt.covered, 2);
    assert_eq!((second_receipt.watermark, second_receipt.group), (3, 2));

    let Outcome::Committed { receipt: r1, .. } = await_outcome(before) else {
        panic!("before did not commit");
    };
    assert_eq!((r1.sequence, r1.group, r1.watermark), (1, 1, 1));
    let Outcome::Committed { receipt: r2, .. } = await_outcome(after_one) else {
        panic!("after-1 did not commit");
    };
    assert_eq!((r2.sequence, r2.group, r2.watermark), (2, 2, 3));
    let Outcome::Committed { receipt: r3, .. } = await_outcome(after_two) else {
        panic!("after-2 did not commit");
    };
    assert_eq!((r3.sequence, r3.group, r3.watermark), (3, 2, 3));

    assert_eq!(engine.monitor().snapshot().sync_calls, 2);
    assert_eq!(engine.cutoff_records(128).len(), 2);
    assert!(engine.cutoff_record(999).is_none());

    runtime.close().unwrap();
}

#[test]
fn cutoff_begin_is_observable_as_waiting_then_completed() {
    let store = Store::new("observe");
    let runtime = Runtime::open(&store.0, long_window_config()).unwrap();
    let engine = runtime.engine();

    let request = engine.submit(proposal("watched", Tier::Ordinary, vec![put(b"W", b"w")]));
    let started = engine.cutoff_begin();
    assert_eq!(started.state, CutoffState::Waiting);
    assert_eq!(started.covered, 1);
    assert!(engine.cutoff_record(started.id).is_some());

    let deadline = Instant::now() + Duration::from_secs(5);
    let final_receipt = loop {
        let receipt = engine.cutoff_record(started.id).unwrap();
        if receipt.state != CutoffState::Waiting {
            break receipt;
        }
        assert!(Instant::now() < deadline, "cutoff stayed waiting too long");
        std::thread::sleep(Duration::from_millis(10));
    };
    assert_eq!(final_receipt.state, CutoffState::Completed);
    assert_eq!((final_receipt.watermark, final_receipt.group), (1, 1));

    let listing = engine.cutoff_records(32);
    assert_eq!(listing.len(), 1);
    assert_eq!(listing[0].state, CutoffState::Completed);

    assert!(matches!(
        await_outcome(request),
        Outcome::Committed { .. }
    ));
    runtime.close().unwrap();
}

#[test]
fn cutoff_state_survives_until_close_and_store_reopens_cleanly() {
    let store = Store::new("reopen-cutoff");
    let config = long_window_config();
    let runtime = Runtime::open(&store.0, config.clone()).unwrap();
    let engine = runtime.engine();
    let request = engine.submit(proposal("persist-me", Tier::Ordinary, vec![put(b"P", b"p")]));
    assert!(engine.cutoff_wait().is_completed());
    assert!(matches!(await_outcome(request), Outcome::Committed { .. }));
    runtime.close().unwrap();

    // Cutoff records are process-local operational state; the WAL and catalog
    // they protected remain fully recoverable.
    let reopened = Runtime::open(&store.0, config).unwrap();
    let engine = reopened.engine();
    assert_eq!(
        engine.catalog().view().get(b"P").unwrap().bytes.as_ref(),
        b"p"
    );
    assert_eq!(engine.cutoff_records(128).len(), 0);
    assert_eq!(engine.monitor().snapshot().sync_calls, 0);
    reopened.close().unwrap();
}
