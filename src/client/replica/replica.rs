use std::path::Path;
use std::sync::Arc;

use crate::journal;
use crate::model::{Group, Proposal};

/// Downstream replica journal.
///
/// Every pulled group is persisted through the same framed, checksummed WAL
/// format the service uses, and each append is synchronized before the
/// downstream acknowledges the group. On reopen an incomplete final frame is
/// truncated exactly as the service recovery does, so the local journal always
/// resumes at the last fully durable group.
pub struct ReplicaStore {
    journal: journal::Journal,
    published: u64,
}

impl ReplicaStore {
    pub fn open(root: &Path) -> Result<Self, String> {
        std::fs::create_dir_all(root)
            .map_err(|error| format!("create replica directory: {error}"))?;
        // The shared journal helper hard-codes ledger.wal plus writer.lock;
        // keep those inside a dedicated subdirectory so replica files never
        // collide with a service store.
        let store = root.join("journal");
        let (journal, _archive, recovery) = journal::open(&store, |_, _| Ok(()))?;
        Ok(Self {
            journal,
            published: recovery.groups,
        })
    }

    pub fn published(&self) -> u64 {
        self.published
    }

    /// Appends the next contiguous group, syncs the frame and records it.
    pub fn append(&mut self, group: &Group) -> Result<(), String> {
        if group.number() != self.published + 1 {
            return Err(format!(
                "replica expects group {} but received group {}",
                self.published + 1,
                group.number()
            ));
        }
        self.journal.append(group, None, |_| {})?;
        self.published = group.number();
        Ok(())
    }

    /// Builds a group from the proposals parsed out of a streamed reply and
    /// checks its coordinates against what the local journal expects.
    pub fn assemble(
        &self,
        number: u64,
        first: u64,
        proposals: Vec<Arc<Proposal>>,
    ) -> Result<Group, String> {
        if number != self.published + 1 {
            return Err(format!(
                "replica expects group {} but stream offered group {number}",
                self.published + 1
            ));
        }
        Group::new(number, first, proposals)
    }
}
