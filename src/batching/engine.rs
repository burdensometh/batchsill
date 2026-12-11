use std::path::Path;
use std::sync::mpsc::{self, Receiver};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crate::catalog::{Catalog, Record};
use crate::journal;
use crate::model::{Policy, Proposal, Receipt, Revision, Ticket, MAX_TRANSACTION_BYTES};
use crate::ops::{Faults, Monitor};
use crate::subscribe::{Pulled, Registry, SubscriptionInfo};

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
    archive: RwLock<journal::GroupArchive>,
    subscriptions: Registry,
    config: Config,
}

impl Engine {
    pub fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    pub fn subscriptions(&self) -> &Registry {
        &self.subscriptions
    }

    pub fn subscribe(&self, name: &Ticket) -> Result<u64, String> {
        self.subscriptions.subscribe(name)
    }

    pub fn pull_subscription(
        &self,
        name: &Ticket,
        max_groups: usize,
    ) -> Result<Vec<Pulled>, String> {
        if max_groups == 0 {
            return Err("a pull must request at least one group".into());
        }
        let cursor = self.subscriptions.cursor_of(name)?;
        // Only a shared lock is needed: pulls never block the commit worker
        // from indexing freshly published groups.
        let archive = self.archive.read().expect("archive lock");
        let published = archive.published();
        let mut pulled = Vec::new();
        let mut number = cursor;
        while number < published && pulled.len() < max_groups {
            number += 1;
            let (group, location) = archive.read(number)?;
            pulled.push(Pulled { group, location });
        }
        Ok(pulled)
    }

    pub fn acknowledge(&self, name: &Ticket, group: u64) -> Result<u64, String> {
        let archive = self.archive.read().expect("archive lock");
        self.subscriptions.ack(&archive, name, group)
    }

    pub fn subscription_report(&self) -> Vec<SubscriptionInfo> {
        let published = self.archive.read().expect("archive lock").published();
        self.subscriptions.snapshot(published)
    }

    /// Records a group in the read-only archive. The worker calls this only
    /// after the group has been published, so frames still in flight can never
    /// be pulled by a downstream.
    pub(super) fn index_published(
        &self,
        group: u64,
        location: journal::GroupLocation,
    ) -> Result<(), String> {
        self.archive
            .write()
            .expect("archive lock")
            .note(group, location)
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
        let (journal, archive, recovery) = journal::open(root, |group, _| catalog.publish(group))?;
        let subscriptions = Registry::open(root)?;
        let engine = Arc::new(Engine {
            queue: Mutex::new(Queue::new(config.policy)),
            changed: Condvar::new(),
            catalog,
            monitor: Monitor::new(recovery),
            faults: Faults::new(config.enable_faults),
            archive: RwLock::new(archive),
            subscriptions,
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
