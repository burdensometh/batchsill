use std::path::Path;
use std::sync::mpsc::{self, Receiver};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crate::catalog::{Catalog, Record};
use crate::journal;
use crate::model::{Policy, Proposal, Receipt, Revision, Ticket, MAX_TRANSACTION_BYTES};
use crate::ops::{Faults, Monitor};

use super::cutoff::{
    CutoffOutcome, CutoffReceipt, CutoffState, CutoffSubmission, CutoffWait,
};
use super::queue::{Queue, QueueSnapshot, Waiter};
use super::worker;

#[derive(Clone, Copy, Debug)]
pub struct Config {
    pub policy: Policy,
    pub seats: usize,
    pub backlog_bytes: usize,
    pub pin_limit: usize,
    pub enable_faults: bool,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            policy: Policy::default(),
            seats: 128,
            backlog_bytes: 8 * 1024 * 1024,
            pin_limit: 32,
            enable_faults: false,
        }
    }
}

impl Config {
    fn validate(self) -> Result<Self, String> {
        self.policy.validate()?;
        if !(1..=4096).contains(&self.seats) || !(1..=1024).contains(&self.pin_limit) {
            return Err("seats must be 1–4096 and reader snapshot slots must be 1–1024".into());
        }
        if !(MAX_TRANSACTION_BYTES..=256 * 1024 * 1024).contains(&self.backlog_bytes) {
            return Err("resident proposal limit must be 65536–268435456 bytes".into());
        }
        Ok(self)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Outcome {
    Committed { receipt: Receipt, replay: bool },
    Failed { reason: Failure, detail: String },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Failure {
    Conflict,
    Busy,
    Closed,
    Aborted,
    Unknown,
}

impl Failure {
    pub fn name(self) -> &'static str {
        match self {
            Self::Conflict => "CONFLICT",
            Self::Busy => "BUSY",
            Self::Closed => "CLOSED",
            Self::Aborted => "ABORTED",
            Self::Unknown => "UNKNOWN",
        }
    }

    pub(super) fn outcome(self, detail: impl Into<String>) -> Outcome {
        Outcome::Failed {
            reason: self,
            detail: detail.into(),
        }
    }
}

pub enum Submission {
    Known(Outcome),
    Pending(Pending),
}

pub struct Pending(Receiver<Outcome>);

impl Pending {
    pub fn wait(self) -> Outcome {
        self.0
            .recv()
            .unwrap_or_else(|_| Failure::Unknown.outcome("commit worker disconnected"))
    }
}

pub struct Engine {
    pub(super) queue: Mutex<Queue>,
    pub(super) changed: Condvar,
    pub(super) catalog: Catalog,
    pub(super) monitor: Monitor,
    pub(super) faults: Faults,
    config: Config,
}

impl Engine {
    pub fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    pub fn monitor(&self) -> &Monitor {
        &self.monitor
    }

    pub fn faults(&self) -> &Faults {
        &self.faults
    }

    pub fn limits(&self) -> Config {
        self.config
    }

    pub fn queue_snapshot(&self) -> QueueSnapshot {
        self.queue
            .lock()
            .expect("queue lock")
            .snapshot(Instant::now())
    }

    pub fn revision(&self) -> Revision {
        self.queue.lock().expect("queue lock").revision
    }

    pub fn set_policy(&self, expected: u64, policy: Policy) -> Result<Revision, String> {
        let mut queue = self.queue.lock().expect("queue lock");
        if queue.closed {
            return Err("writer admission is closed".into());
        }
        let revision = queue.replace_policy(expected, policy)?;
        self.changed.notify_one();
        Ok(revision)
    }

    /// Take a write cutoff point and wait until every transaction accepted at
    /// the boundary is synchronized and published.
    ///
    /// Returns [`CutoffSubmission::Known`] immediately when the point is
    /// already terminal (an empty store or a writer that has already failed);
    /// otherwise the returned [`CutoffWait`] resolves when the commit worker
    /// drains the boundary. Later submissions keep being admitted and sit behind
    /// the cutoff barrier, so they neither belong to this wait nor delay it.
    pub fn cutoff(&self) -> CutoffSubmission {
        let (reply, receiver) = mpsc::channel::<CutoffOutcome>();
        let mut queue = self.queue.lock().expect("queue lock");
        // Read catalog coordinates while holding the queue lock so a cutoff
        // born completed reports the exact published point even if a group
        // publishes concurrently with creation.
        let size = self.catalog.size();
        let receipt = queue.register_cutoff(Some(reply), size.watermark, size.group);
        if receipt.state == CutoffState::Waiting {
            self.changed.notify_one();
            CutoffSubmission::Pending(CutoffWait(receiver))
        } else {
            let outcome = match receipt.state {
                CutoffState::Completed => CutoffOutcome::Completed(receipt),
                CutoffState::Failed => CutoffOutcome::Failed(receipt),
                CutoffState::Waiting => unreachable!("register_cutoff returned waiting"),
            };
            CutoffSubmission::Known(outcome)
        }
    }

    /// Create a cutoff without a blocking waiter. The record starts as
    /// `waiting` (or is already terminal) and is observed through
    /// [`Engine::cutoff_record`], [`Engine::cutoff_records`] or STATUS.
    pub fn cutoff_begin(&self) -> CutoffReceipt {
        let mut queue = self.queue.lock().expect("queue lock");
        let size = self.catalog.size();
        let receipt = queue.register_cutoff(None, size.watermark, size.group);
        if receipt.state == CutoffState::Waiting {
            self.changed.notify_one();
        }
        receipt
    }

    /// Query one cutoff by id. Waiting rows report the live published
    /// watermark/group; terminal rows report the point's final coordinates.
    pub fn cutoff_record(&self, id: u64) -> Option<CutoffReceipt> {
        let size = self.catalog.size();
        let queue = self.queue.lock().expect("queue lock");
        queue.cutoff_receipt(id, size.watermark, size.group)
    }

    /// Return up to `limit` recent cutoff records in creation order.
    pub fn cutoff_records(&self, limit: usize) -> Vec<CutoffReceipt> {
        let size = self.catalog.size();
        let queue = self.queue.lock().expect("queue lock");
        queue.cutoff_receipts(limit, size.watermark, size.group)
    }

    /// Worker hook: a batch with the given highest accept sequence has been
    /// synced and published. Resolve due cutoffs and wake the selector.
    pub(super) fn advance_cutoffs(&self, last_accept: u64, watermark: u64, group: u64) {
        let changed = {
            let mut queue = self.queue.lock().expect("queue lock");
            queue.note_published(last_accept, watermark, group)
        };
        if changed {
            self.changed.notify_all();
        }
    }

    /// Blocking convenience used by callers that only need the final result.
    pub fn cutoff_wait(&self) -> CutoffOutcome {
        match self.cutoff() {
            CutoffSubmission::Known(outcome) => outcome,
            CutoffSubmission::Pending(wait) => wait.wait(),
        }
    }

    pub fn record(&self, ticket: &Ticket) -> Lookup {
        let queue = self.queue.lock().expect("queue lock");
        if let Some(record) = self.catalog.record(ticket) {
            Lookup::Committed(record)
        } else if queue.lookup(ticket).is_some() {
            Lookup::Pending
        } else if queue.fatal.is_some() {
            Lookup::Indeterminate
        } else {
            Lookup::Absent
        }
    }

    pub fn submit(&self, proposal: Proposal) -> Submission {
        let mut queue = self.queue.lock().expect("queue lock");
        let tier = proposal.tier();
        if let Some(committed) = self.catalog.record(proposal.ticket()) {
            if committed.same_mutations(&proposal) {
                self.monitor.replayed(tier, Duration::ZERO);
                return Submission::Known(Outcome::Committed {
                    receipt: committed.receipt,
                    replay: true,
                });
            }
            self.monitor.rejected(tier);
            return Submission::Known(
                Failure::Conflict.outcome("ticket already committed with other mutations"),
            );
        }
        if queue.closed {
            self.monitor.rejected(tier);
            return Submission::Known(Failure::Closed.outcome("writer admission is closed"));
        }

        let flight = queue.lookup(proposal.ticket());
        if flight.is_some_and(|existing| !existing.proposal.same_mutations(&proposal)) {
            self.monitor.rejected(tier);
            return Submission::Known(
                Failure::Conflict.outcome("ticket in flight with other mutations"),
            );
        }

        let joining = flight.is_some();
        if queue.seats >= self.config.seats {
            self.monitor.rejected(tier);
            return Submission::Known(Failure::Busy.outcome("all request seats are occupied"));
        }
        if !joining && queue.bytes + proposal.encoded_len() > self.config.backlog_bytes {
            self.monitor.rejected(tier);
            return Submission::Known(
                Failure::Busy.outcome("resident proposal byte limit reached"),
            );
        }
        let (reply, outcome) = mpsc::channel();
        let waiter = Waiter {
            tier,
            accepted: Instant::now(),
            reply,
        };
        if joining {
            queue.join(proposal.ticket(), waiter);
        } else {
            queue.insert(Arc::new(proposal), waiter);
        }
        self.monitor.accepted(tier);
        self.changed.notify_one();
        Submission::Pending(Pending(outcome))
    }

    fn close(&self) {
        self.queue.lock().expect("queue lock").closed = true;
        self.changed.notify_all();
    }
}

pub enum Lookup {
    Committed(Record),
    Pending,
    Indeterminate,
    Absent,
}

pub struct Runtime {
    engine: Arc<Engine>,
    worker: Option<JoinHandle<()>>,
}

impl Runtime {
    pub fn open(root: &Path, config: Config) -> Result<Self, String> {
        let config = config.validate()?;
        let catalog = Catalog::new(config.pin_limit);
        let (journal, recovery) = journal::open(root, |group, _| catalog.publish(group))?;
        let engine = Arc::new(Engine {
            queue: Mutex::new(Queue::new(config.policy)),
            changed: Condvar::new(),
            catalog,
            monitor: Monitor::new(recovery),
            faults: Faults::new(config.enable_faults),
            config,
        });
        let worker_engine = Arc::clone(&engine);
        let worker = thread::Builder::new()
            .name("batchsill-wal".into())
            .spawn(move || worker::run(&worker_engine, journal))
            .map_err(|error| format!("start commit worker: {error}"))?;
        Ok(Self {
            engine,
            worker: Some(worker),
        })
    }

    pub fn engine(&self) -> Arc<Engine> {
        Arc::clone(&self.engine)
    }

    pub fn close(mut self) -> Result<(), String> {
        self.engine.close();
        let worker = self.worker.take().expect("runtime owns worker");
        worker
            .join()
            .map_err(|_| String::from("commit worker panicked"))?;
        if let Some(fatal) = self.engine.queue_snapshot().fatal {
            return Err(fatal);
        }
        Ok(())
    }
}

impl Drop for Runtime {
    fn drop(&mut self) {
        self.engine.close();
    }
}

#[cfg(test)]
mod cutoff_failure_surface {
    use super::*;
    use crate::catalog::Catalog;
    use crate::journal::{Recovery, Tail};
    use crate::ops::{Faults, Monitor};

    fn failed_engine() -> Arc<Engine> {
        let config = Config::default();
        let catalog = Catalog::new(config.pin_limit);
        let recovery = Recovery {
            groups: 0,
            watermark: 0,
            end: 16,
            scanned_len: 16,
            tail: Tail::Clean,
        };
        Arc::new(Engine {
            queue: Mutex::new(Queue::new(config.policy)),
            changed: Condvar::new(),
            catalog,
            monitor: Monitor::new(recovery),
            faults: Faults::new(false),
            config,
        })
    }

    #[test]
    fn cutoff_after_writer_fatal_is_observed_failed_everywhere() {
        let engine = failed_engine();
        engine.queue.lock().expect("queue").fatal = Some("sync WAL at byte 104: EIO".into());

        let begun = engine.cutoff_begin();
        assert_eq!(begun.state, CutoffState::Failed);
        assert!(begun.error.as_deref().unwrap().contains("EIO"));

        match engine.cutoff() {
            CutoffSubmission::Known(CutoffOutcome::Failed(receipt)) => {
                assert_eq!(receipt.id, 2);
                assert_eq!(receipt.state, CutoffState::Failed);
            }
            _ => panic!("expected a known failed cutoff"),
        }

        let queried = engine.cutoff_record(1).expect("record exists");
        assert_eq!(queried.state, CutoffState::Failed);
        assert_eq!(engine.cutoff_records(128).len(), 2);

        let snapshot = engine.queue_snapshot();
        assert_eq!(snapshot.cutoff_failed, 2);
        assert_eq!(snapshot.cutoff_waiting, 0);
        assert_eq!(snapshot.cutoff_last, Some((2, CutoffState::Failed)));
        assert!(snapshot.fatal.is_some());
    }
}
