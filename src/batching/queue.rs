use std::collections::{HashMap, VecDeque};
use std::sync::mpsc::Sender;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::journal::GROUP_OVERHEAD;
use crate::model::{Policy, Proposal, Revision, Ticket, Tier};

use super::Outcome;

pub(super) struct Waiter {
    pub tier: Tier,
    pub accepted: Instant,
    pub reply: Sender<Outcome>,
}

pub(super) struct Flight {
    pub proposal: Arc<Proposal>,
    pub waiters: Vec<Waiter>,
}

pub(super) struct Queued {
    pub proposal: Arc<Proposal>,
    pub received: Instant,
}

pub(super) struct Queue {
    pub revision: Revision,
    pub queue: VecDeque<Queued>,
    pub inflight: HashMap<Ticket, Flight>,
    pub seats: usize,
    pub bytes: usize,
    pub closed: bool,
    pub fatal: Option<String>,
}

#[derive(Clone, Debug)]
pub struct QueueSnapshot {
    pub pending: usize,
    pub ordinary: usize,
    pub rush: usize,
    pub ordinary_oldest: Duration,
    pub rush_oldest: Duration,
    pub pending_bytes: usize,
    pub resident_bytes: usize,
    pub seated: usize,
    pub unique: usize,
    pub closed: bool,
    pub fatal: Option<String>,
    pub revision: Revision,
}

pub(super) enum Selection {
    Empty,
    Until(Instant),
    Ready(usize),
}

impl Queue {
    pub fn new(policy: Policy) -> Self {
        Self {
            revision: Revision {
                generation: 1,
                policy,
            },
            queue: VecDeque::new(),
            inflight: HashMap::new(),
            seats: 0,
            bytes: 0,
            closed: false,
            fatal: None,
        }
    }

    /// Reopen admission after an in-process journal recovery. Every inflight
    /// request has already received a terminal outcome and the queue itself was
    /// drained, so only the fatal/closed flags need clearing.
    pub fn reset(&mut self) {
        debug_assert!(self.queue.is_empty() && self.inflight.is_empty());
        debug_assert_eq!(self.seats, 0);
        debug_assert_eq!(self.bytes, 0);
        self.closed = false;
        self.fatal = None;
    }

    pub fn replace_policy(&mut self, expected: u64, policy: Policy) -> Result<Revision, String> {
        let policy = policy.validate()?;
        if self.revision.generation != expected {
            return Err(format!(
                "policy revision changed from {expected} to {}",
                self.revision.generation
            ));
        }
        let generation = expected
            .checked_add(1)
            .ok_or("policy revision space exhausted")?;
        self.revision = Revision { generation, policy };
        Ok(self.revision)
    }

    pub fn insert(&mut self, proposal: Arc<Proposal>, waiter: Waiter) {
        self.bytes += proposal.encoded_len();
        self.seats += 1;
        let received = waiter.accepted;
        self.inflight.insert(
            proposal.ticket().clone(),
            Flight {
                proposal: Arc::clone(&proposal),
                waiters: vec![waiter],
            },
        );
        self.queue.push_back(Queued { proposal, received });
    }

    pub fn lookup(&self, ticket: &Ticket) -> Option<&Flight> {
        self.inflight.get(ticket)
    }

    pub fn join(&mut self, ticket: &Ticket, waiter: Waiter) {
        if let Some(flight) = self.inflight.get_mut(ticket) {
            flight.waiters.push(waiter);
            self.seats += 1;
        }
    }

    pub fn remove(&mut self, ticket: &Ticket) -> Option<Flight> {
        let flight = self.inflight.remove(ticket)?;
        self.seats -= flight.waiters.len();
        self.bytes -= flight.proposal.encoded_len();
        Some(flight)
    }

    pub fn snapshot(&self, now: Instant) -> QueueSnapshot {
        let mut snapshot = QueueSnapshot {
            pending: self.queue.len(),
            ordinary: 0,
            rush: 0,
            ordinary_oldest: Duration::ZERO,
            rush_oldest: Duration::ZERO,
            pending_bytes: 0,
            resident_bytes: self.bytes,
            seated: self.seats,
            unique: self.inflight.len(),
            closed: self.closed,
            fatal: self.fatal.clone(),
            revision: self.revision,
        };
        for queued in &self.queue {
            let age = now.saturating_duration_since(queued.received);
            snapshot.pending_bytes += queued.proposal.encoded_len();
            match queued.proposal.tier() {
                Tier::Ordinary => {
                    snapshot.ordinary += 1;
                    snapshot.ordinary_oldest = snapshot.ordinary_oldest.max(age);
                }
                Tier::Rush => {
                    snapshot.rush += 1;
                    snapshot.rush_oldest = snapshot.rush_oldest.max(age);
                }
            }
        }
        snapshot
    }

    pub fn selection(&self, now: Instant) -> Selection {
        let Some(first) = self.queue.front() else {
            return Selection::Empty;
        };
        let policy = self.revision.policy;
        let mut deadline = first.received + policy.wait_for(first.proposal.tier());
        let mut bytes = GROUP_OVERHEAD;
        let mut count = 0;
        for entry in &self.queue {
            let next = bytes + entry.proposal.encoded_len();
            if next > policy.group_bytes {
                return Selection::Ready(count);
            }
            count += 1;
            bytes = next;
            deadline = deadline.min(entry.received + policy.wait_for(entry.proposal.tier()));
            if count == policy.group_items || bytes == policy.group_bytes {
                return Selection::Ready(count);
            }
        }

        if self.closed || deadline <= now {
            Selection::Ready(count)
        } else {
            Selection::Until(deadline)
        }
    }
}
