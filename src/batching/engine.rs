use std::path::Path;
use std::sync::mpsc::{self, Receiver};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crate::catalog::{Catalog, Record};
use crate::journal;
use crate::model::{Policy, Proposal, Receipt, Revision, Ticket, MAX_TRANSACTION_BYTES};
use crate::ops::{Faults, Monitor};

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
    pub(super) worker: Mutex<WorkerSlot>,
    config: Config,
}

/// The commit worker thread while it runs, or the journal it returned after
/// exiting. The journal (and therefore the WAL descriptor and writer lock)
/// stays inside the process for the lifetime of the engine.
pub(super) enum WorkerSlot {
    Running(JoinHandle<journal::Journal>),
    Parked(Option<journal::Journal>),
}

impl WorkerSlot {
    fn take_journal(&mut self) -> journal::Journal {
        match std::mem::replace(self, WorkerSlot::Parked(None)) {
            WorkerSlot::Running(handle) => handle
                .join()
                .expect("commit worker panicked while handing back the journal"),
            WorkerSlot::Parked(Some(journal)) => journal,
            WorkerSlot::Parked(None) => unreachable!("worker slot parked without a journal"),
        }
    }
}

/// Spawn the commit worker and park its handle in the slot. Used only on the
/// open path, where no slot lock is held.
fn spawn_worker(engine: &Arc<Engine>, journal: journal::Journal) {
    let handle = build_worker(engine, journal);
    *engine.worker.lock().expect("worker slot lock") = WorkerSlot::Running(handle);
}

/// Build the worker thread without touching the slot lock, so recovery can
/// install it while still holding that lock.
fn build_worker(
    engine: &Arc<Engine>,
    journal: journal::Journal,
) -> JoinHandle<journal::Journal> {
    let worker_engine = Arc::clone(engine);
    thread::Builder::new()
        .name("batchsill-wal".into())
        .spawn(move || worker::run(&worker_engine, journal))
        .expect("start commit worker")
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

    /// Whether the writer has stopped after a fatal I/O failure and is waiting
    /// for an operator-issued recovery.
    pub fn is_degraded(&self) -> bool {
        self.queue.lock().expect("queue lock").fatal.is_some()
    }

    /// In-process recovery: re-scan the same WAL on the same descriptor, drop
    /// any incomplete trailing frame, reset admission and restart the commit
    /// worker. Published catalog views (including pinned snapshots) stay
    /// available throughout because they are never touched here.
    pub fn recover(self: &Arc<Self>) -> Result<RecoveryReport, String> {
        let degraded = {
            let queue = self.queue.lock().expect("queue lock");
            queue.fatal.clone()
        };
        let Some(problem) = degraded else {
            return Err("writer is healthy; recovery is only allowed after a failure".into());
        };

        let mut slot = self.worker.lock().expect("worker slot lock");
        // Re-check under the worker lock so concurrent RECOVER calls cannot
        // both reopen the journal.
        if self.queue.lock().expect("queue lock").fatal.is_none() {
            return Err("writer already recovered".into());
        }
        let journal = slot.take_journal();
        let (journal, recovery) = journal.reopen(|group, _location| {
            // A frame whose sync failed was never published in memory, even
            // though its full bytes reached storage. Re-publish every retained
            // frame the catalog does not yet cover — the same replay a fresh
            // process performs. Frames already published are skipped by the
            // catalog's contiguous-watermark check.
            if self.catalog.view().watermark() < group.watermark() {
                self.catalog.publish(group)?;
            }
            Ok(())
        })?;

        let mut queue = self.queue.lock().expect("queue lock");
        queue.reset();
        drop(queue);
        self.monitor.reopening(recovery);
        self.faults.reset();
        // The slot lock is still held from above; build without re-locking.
        *slot = WorkerSlot::Running(build_worker(self, journal));
        drop(slot);
        self.changed.notify_all();
        Ok(RecoveryReport {
            previous_failure: problem,
            recovery,
        })
    }
}

#[derive(Clone, Debug)]
pub struct RecoveryReport {
    pub previous_failure: String,
    pub recovery: journal::Recovery,
}

pub enum Lookup {
    Committed(Record),
    Pending,
    Indeterminate,
    Absent,
}

pub struct Runtime {
    engine: Arc<Engine>,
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
            worker: Mutex::new(WorkerSlot::Parked(None)),
            config,
        });
        spawn_worker(&engine, journal);
        Ok(Self { engine })
    }

    pub fn engine(&self) -> Arc<Engine> {
        Arc::clone(&self.engine)
    }

    pub fn recover(&self) -> Result<RecoveryReport, String> {
        self.engine.recover()
    }

    pub fn close(self) -> Result<(), String> {
        self.engine.close();
        let mut slot = self
            .engine
            .worker
            .lock()
            .expect("worker slot lock");
        // Park the journal so its file descriptor and writer lock release on
        // drop after every queued request has settled.
        let _journal = slot.take_journal();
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
