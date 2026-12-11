use std::fs;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use batchsill::batching::{Config, Failure, Lookup, Outcome, Runtime, Submission};
use batchsill::catalog::Range;
use batchsill::model::{Group, Operation, Proposal, Receipt, Ticket, Tier};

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

fn delete(key: &[u8]) -> Operation {
    Operation::Delete { key: key.to_vec() }
}

fn digest_of(proposal: Proposal) -> u64 {
    let group = Group::new(1, 1, vec![std::sync::Arc::new(proposal)]).unwrap();
    Receipt::for_entry(&group, &group.entries()[0]).digest
}

#[test]
fn receipt_digest_separates_content_empty_values_and_deletes() {
    let base = digest_of(proposal("t", Tier::Ordinary, vec![put(b"k", b"v")]));
    assert_eq!(
        base,
        digest_of(proposal("t", Tier::Ordinary, vec![put(b"k", b"v")])),
        "digest must be deterministic",
    );
    assert_eq!(
        base,
        digest_of(proposal("other-ticket", Tier::Rush, vec![put(b"k", b"v")])),
        "ticket and tier are compared as receipt fields, not hashed",
    );
    assert_ne!(
        base,
        digest_of(proposal("t", Tier::Ordinary, vec![put(b"k", b"w")])),
        "written content changes the digest",
    );
    assert_ne!(
        digest_of(proposal("t", Tier::Ordinary, vec![put(b"k", b"")])),
        digest_of(proposal("t", Tier::Ordinary, vec![delete(b"k")])),
        "an empty value is not a delete",
    );
    assert_ne!(
        digest_of(proposal(
            "t",
            Tier::Ordinary,
            vec![put(b"a", b"1"), put(b"b", b"2")],
        )),
        digest_of(proposal(
            "t",
            Tier::Ordinary,
            vec![put(b"b", b"2"), put(b"a", b"1")],
        )),
        "operation order is significant",
    );
}

#[test]
fn receipt_digest_survives_reopen_from_full_copy() {
    let original = Store::new("copy-source");
    let mut config = Config::default();
    config.policy.group_items = 1;
    let runtime = Runtime::open(&original.0, config).unwrap();
    let engine = runtime.engine();
    let request = proposal(
        "kept",
        Tier::Ordinary,
        vec![put(b"live", b""), delete(b"gone")],
    );
    let Outcome::Committed {
        receipt,
        replay: false,
    } = await_outcome(engine.submit(request.clone()))
    else {
        panic!("transaction did not commit");
    };
    assert_eq!(
        engine.catalog().view().get(b"live").unwrap().bytes.as_ref(),
        b"",
        "an empty put stores an empty value, not a tombstone",
    );
    runtime.close().unwrap();

    let copy = Store::new("copy-target");
    fs::create_dir(&copy.0).unwrap();
    for entry in fs::read_dir(&original.0).unwrap() {
        let entry = entry.unwrap();
        fs::copy(entry.path(), copy.0.join(entry.file_name())).unwrap();
    }

    let reopened = Runtime::open(&copy.0, config).unwrap();
    let engine = reopened.engine();
    let Lookup::Committed(record) = engine.record(&Ticket::new("kept").unwrap()) else {
        panic!("receipt missing after reopen from a full copy");
    };
    assert_eq!(record.receipt, receipt);
    assert_eq!(
        await_outcome(engine.submit(request)),
        Outcome::Committed {
            receipt,
            replay: true
        },
        "replayed receipt from the copy must match, digest included",
    );
    reopened.close().unwrap();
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
