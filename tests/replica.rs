use std::fs;
use std::io::Write;
use std::sync::Arc;

use batchsill::client::testonly::ReplicaStore;
use batchsill::model::{Operation, Proposal, Ticket, Tier};

struct Dir(std::path::PathBuf);

impl Dir {
    fn new(label: &str) -> Self {
        let time = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        Self(std::env::temp_dir().join(format!(
            "batchsill-replica-{label}-{}-{time}",
            std::process::id()
        )))
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn proposal(ticket: &str, key: &[u8], value: &[u8]) -> Arc<Proposal> {
    Arc::new(Proposal::new(
        Ticket::new(ticket).unwrap(),
        Tier::Ordinary,
        vec![Operation::Put {
            key: key.to_vec(),
            value: value.to_vec(),
        }],
    )
    .unwrap())
}

#[test]
fn replica_resumes_at_last_durable_group_and_truncates_a_torn_frame() {
    let dir = Dir::new("torn");
    let mut store = ReplicaStore::open(&dir.0).unwrap();
    assert_eq!(store.published(), 0);

    for index in 1..=3u64 {
        let key = format!("k{index}");
        let group = store
            .assemble(
                index,
                index,
                vec![proposal(&format!("t{index}"), key.as_bytes(), b"v")],
            )
            .unwrap();
        store.append(&group).unwrap();
    }
    assert_eq!(store.published(), 3);

    // A group out of order is refused.
    let wrong = store.assemble(5, 5, vec![proposal("t5", b"k5", b"v")]);
    assert!(wrong.is_err());
    drop(store);

    // Reopen cleanly: the durable groups are still there.
    let store = ReplicaStore::open(&dir.0).unwrap();
    assert_eq!(store.published(), 3);
    drop(store);

    // Append garbage past the last complete frame to simulate a torn write.
    let wal = dir.0.join("journal").join("ledger.wal");
    let before = fs::metadata(&wal).unwrap().len();
    let mut file = fs::OpenOptions::new().append(true).open(&wal).unwrap();
    file.write_all(b"partial-frame-bytes").unwrap();
    file.flush().unwrap();
    let after = fs::metadata(&wal).unwrap().len();
    assert!(after > before);

    let store = ReplicaStore::open(&dir.0).unwrap();
    assert_eq!(store.published(), 3);
    assert_eq!(fs::metadata(&wal).unwrap().len(), before);
    drop(store);
}
