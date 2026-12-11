use std::path::Path;
use std::net::SocketAddr;
use std::sync::mpsc::{self, Receiver};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crate::catalog::{Catalog, Record};
use crate::journal;
use crate::model::{
    Policy, Proposal, Receipt, Revision, Ticket, Tier, MAX_TRANSACTION_BYTES,
};
use crate::ops::{Faults, Monitor};

use super::queue::{Queue, QueueSnapshot, Waiter};
use super::worker;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Config {
    pub policy: Policy,
    pub seats: usize,
    /// Seats held back exclusively for rush admissions. Ordinary requests
    /// may use only `seats - rush_seats` seats; rush traffic may use the
    /// reserve (and any ordinary share that is idle).
    pub rush_seats: usize,
    pub backlog_bytes: usize,
    pub pin_limit: usize,
    pub enable_faults: bool,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            policy: Policy::default(),
            seats: 128,
            rush_seats: 16,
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
        // A small explicit seat cap (for example in a pressure test) must not
        // leave the reserved share larger than the whole pool. When the
        // configured reserve is the default value and the pool was shrunk,
        // derive a proportional reserve that still leaves room for ordinary
        // admissions.
        let rush_seats = if self.rush_seats <= self.seats {
            self.rush_seats
        } else {
            self.seats.div_ceil(4).clamp(1, self.seats)
        };
        Ok(Self {
            rush_seats,
            ..self
        })
    }
}

/// Which admission share a submission draws its seat from.
///
/// The direct library API derives the class from the declared transaction
/// tier. The reserved rush listener forces [`SeatClass::Rush`]; the ordinary
/// data listener keeps tier-derived admission so the existing mixed-tier
/// workflows are unchanged.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SeatClass {
    Ordinary,
    Rush,
}

impl SeatClass {
    pub fn for_tier(tier: Tier) -> Self {
        match tier {
            Tier::Ordinary => Self::Ordinary,
            Tier::Rush => Self::Rush,
        }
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
    pub(super) gateway: Mutex<GatewayInfo>,
    config: Config,
}

/// Connection endpoints exposed by the gateway, surfaced through STATUS so
/// operators and clients can discover the reserved rush lane over the
/// existing protocol.
#[derive(Clone, Debug, Default)]
pub struct GatewayInfo {
    pub rush_address: Option<SocketAddr>,
    pub rush_sessions: usize,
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

    pub fn set_rush_listener(&self, address: Option<SocketAddr>, sessions: usize) {
        let mut gateway = self.gateway.lock().expect("gateway lock");
        gateway.rush_address = address;
        gateway.rush_sessions = sessions;
    }

    pub fn rush_listener(&self) -> Option<SocketAddr> {
        self.gateway.lock().expect("gateway lock").rush_address
    }

    pub fn rush_session_limit(&self) -> usize {
        self.gateway.lock().expect("gateway lock").rush_sessions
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
        let class = SeatClass::for_tier(proposal.tier());
        self.submit_class(proposal, class)
    }

    /// Submit through an explicit admission share. The rush listener uses
    /// [`SeatClass::Rush`] so its connections draw from the reserved seats.
    pub fn submit_class(&self, proposal: Proposal, class: SeatClass) -> Submission {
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
        // The total pool is the hard ceiling for every waiting recipient.
        if queue.seats >= self.config.seats {
            self.monitor.rejected(tier);
            return Submission::Known(Failure::Busy.outcome("all request seats are occupied"));
        }
        // A brand-new ordinary transaction may only fill its own share; the
        // rush reserve is invisible to ordinary admission. Rush admissions
        // are bounded by the total ceiling above and always find the reserve
        // free when the ordinary share is full.
        if !joining && class == SeatClass::Ordinary && queue.ordinary_seats >= queue.ordinary_capacity()
        {
            self.monitor.rejected(tier);
            return Submission::Known(Failure::Busy.outcome(
                "ordinary admission share is full; rush seats are reserved for rush tickets",
            ));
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
            class,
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
            queue: Mutex::new(Queue::new(
                config.policy,
                config.seats,
                config.rush_seats,
            )),
            changed: Condvar::new(),
            catalog,
            monitor: Monitor::new(recovery),
            faults: Faults::new(config.enable_faults),
            gateway: Mutex::new(GatewayInfo::default()),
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
