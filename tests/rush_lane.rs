use std::fs;
use std::path::PathBuf;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use batchsill::batching::{
    Config, Failure, Outcome, Runtime, Submission,
};
use batchsill::model::{Operation, Proposal, Ticket, Tier};
use batchsill::ops::Fault;

struct Store(PathBuf);

impl Store {
    fn new(label: &str) -> Self {
        let time = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        Self(std::env::temp_dir().join(format!(
            "batchsill-rush-{label}-{}-{time}",
            std::process::id()
        )))
    }
}

impl Drop for Store {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn proposal(ticket: &str, tier: Tier) -> Proposal {
    Proposal::new(
        Ticket::new(ticket).unwrap(),
        tier,
        vec![Operation::Put {
            key: ticket.as_bytes().to_vec(),
            value: b"v".to_vec(),
        }],
    )
    .unwrap()
}

fn await_outcome(request: Submission) -> Outcome {
    match request {
        Submission::Pending(pending) => pending.wait(),
        Submission::Known(outcome) => outcome,
    }
}

/// Ordinary admissions fill only `seats - rush_seats`; rush tickets keep the
/// reserved share available even while the ordinary share is full. Every
/// ticket still commits through the single WAL writer after a real sync, and
/// ordinary admission recovers once the stalled group drains.
#[test]
fn rush_seats_are_reserved_and_ordinary_recovers_after_drain() {
    let store = Store::new("reserve");
    let mut config = Config::default();
    config.seats = 6;
    config.rush_seats = 2;
    config.policy.group_items = 128;
    config.policy.ordinary_wait_ms = 0;
    config.policy.rush_wait_ms = 0;
    config.enable_faults = true;

    let runtime = Runtime::open(&store.0, config).unwrap();
    let engine = runtime.engine();

    let gate = engine
        .faults()
        .arm(Fault::BeforeSync, Duration::from_secs(60))
        .expect("fault gate arms");

    // Fill the ordinary share: capacity is 6 - 2 = 4 seats. The first group
    // stalls at before_sync so the seats stay occupied until release.
    let mut pending: Vec<(String, Submission)> = Vec::new();
    for index in 0..4 {
        let ticket = format!("ord-{index}");
        let request = engine.submit(proposal(&ticket, Tier::Ordinary));
        assert!(
            matches!(request, Submission::Pending(_)),
            "ordinary {ticket} should be seated"
        );
        pending.push((ticket, request));
    }
    std::thread::sleep(Duration::from_millis(300));

    let snapshot = engine.queue_snapshot();
    assert_eq!(snapshot.ordinary_capacity, 4);
    assert_eq!(snapshot.rush_reserve, 2);
    assert_eq!(snapshot.ordinary_seated, 4, "four ordinary waiters seated");
    assert_eq!(snapshot.rush_seated, 0);
    assert_eq!(snapshot.seated, 4);

    // The ordinary share is full: another ordinary ticket is rejected BUSY
    // rather than borrowing the rush reserve.
    let overflow = engine.submit(proposal("ord-overflow", Tier::Ordinary));
    assert!(matches!(
        await_outcome(overflow),
        Outcome::Failed {
            reason: Failure::Busy,
            ..
        }
    ));

    // Rush still gets its two reserved seats through the same engine.
    for index in 0..2 {
        let ticket = format!("rush-{index}");
        let request = engine.submit(proposal(&ticket, Tier::Rush));
        assert!(
            matches!(request, Submission::Pending(_)),
            "rush {ticket} must use the reserved share"
        );
        pending.push((ticket, request));
    }
    let rush_overflow = engine.submit(proposal("rush-overflow", Tier::Rush));
    assert!(matches!(
        await_outcome(rush_overflow),
        Outcome::Failed {
            reason: Failure::Busy,
            ..
        }
    ));

    let snapshot = engine.queue_snapshot();
    assert_eq!(snapshot.ordinary_seated, 4);
    assert_eq!(snapshot.rush_seated, 2);
    assert_eq!(snapshot.seated, 6, "total hard ceiling reached");

    // Release the stalled writer group; both tiers must now reach disk and
    // receive their receipts.
    engine
        .faults()
        .release(gate.generation)
        .expect("fault gate releases");

    let mut receipts = std::collections::HashMap::new();
    let mut sequences = Vec::new();
    for (ticket, request) in pending.drain(..) {
        match await_outcome(request) {
            Outcome::Committed { receipt, replay } => {
                assert!(!replay, "fresh submission {ticket} should not replay");
                sequences.push(receipt.sequence);
                receipts.insert(ticket, receipt);
            }
            Outcome::Failed { reason, detail } => {
                panic!("{ticket} did not commit: {reason:?} {detail}")
            }
        }
    }

    sequences.sort_unstable();
    assert_eq!(sequences, vec![1, 2, 3, 4, 5, 6]);
    for index in 0..4 {
        assert_eq!(
            receipts[&format!("ord-{index}")].tier,
            Tier::Ordinary,
            "ordinary tier is preserved on the receipt"
        );
    }
    for index in 0..2 {
        assert_eq!(
            receipts[&format!("rush-{index}")].tier,
            Tier::Rush,
            "rush tier is preserved on the receipt"
        );
    }
    assert!(engine.monitor().snapshot().sync_calls >= 1);
    assert_eq!(engine.catalog().view().watermark(), 6);

    // After the busy group drained, ordinary admission works again and the
    // new ticket is durably committed.
    let recovered = engine.submit(proposal("ord-after", Tier::Ordinary));
    let Outcome::Committed { receipt, replay } = await_outcome(recovered) else {
        panic!("ordinary admission did not recover after drain");
    };
    assert!(!replay);
    assert_eq!(receipt.sequence, 7);
    assert_eq!(engine.catalog().view().watermark(), 7);

    runtime.close().unwrap();
}

/// The reservation must not change the global admission contract: with the
/// default pool a mixed burst of ordinary and rush tickets all commits and
/// shares contiguous sequence coordinates.
#[test]
fn mixed_tiers_still_share_one_writer_and_sequence_space() {
    let store = Store::new("mixed");
    let mut config = Config::default();
    config.policy.group_items = 8;
    config.policy.ordinary_wait_ms = 1_000;
    config.policy.rush_wait_ms = 1;
    let runtime = Runtime::open(&store.0, config).unwrap();
    let engine = runtime.engine();

    let mut requests = Vec::new();
    for index in 0..8 {
        let tier = if index % 3 == 0 {
            Tier::Rush
        } else {
            Tier::Ordinary
        };
        requests.push((format!("mix-{index}"), engine.submit(proposal(&format!("mix-{index}"), tier))));
    }
    let mut sequences = Vec::new();
    for (ticket, request) in requests {
        match await_outcome(request) {
            Outcome::Committed { receipt, .. } => {
                assert_eq!(receipt.ticket.as_str(), ticket);
                sequences.push(receipt.sequence);
            }
            Outcome::Failed { reason, detail } => panic!("{ticket} failed: {reason:?} {detail}"),
        }
    }
    sequences.sort_unstable();
    assert_eq!(sequences, (1..=8).collect::<Vec<_>>());
    runtime.close().unwrap();
}
