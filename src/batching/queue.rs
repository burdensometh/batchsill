use std::collections::{HashMap, VecDeque};
use std::sync::mpsc::Sender;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::journal::GROUP_OVERHEAD;
use crate::model::{Policy, Proposal, Revision, Ticket, Tier};

use super::cutoff::{Cutoff, CutoffOutcome, CutoffReceipt, CutoffState};
use super::Outcome;

/// Maximum number of cutoff records retained for `CUTOFFS`/STATUS inspection.
/// Waiting records are never evicted; only the oldest terminal records age out.
pub(super) const CUTOFF_HISTORY_LIMIT: usize = 128;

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
    /// Monotonic sequence assigned to this distinct accepted transaction.
    pub accept_seq: u64,
}

/// An item in the FIFO selection stream.
///
/// [`QueueItem::Entry`] is one accepted transaction waiting to be grouped.
/// [`QueueItem::Barrier`] is a cutoff boundary: selection only drains entries
/// ahead of the first barrier, so a cutoff never waits on transactions accepted
/// after it and later requests never delay the cutoff wait.
pub(super) enum QueueItem {
    Entry(Queued),
    Barrier { cutoff: u64 },
}

pub(super) struct Queue {
    pub revision: Revision,
    pub queue: VecDeque<QueueItem>,
    pub inflight: HashMap<Ticket, Flight>,
    pub seats: usize,
    pub bytes: usize,
    pub closed: bool,
    pub fatal: Option<String>,
    /// Number of distinct transactions accepted since this process opened.
    pub accept_count: u64,
    /// Accept-sequence prefix already committed and published by the worker.
    pub published_count: u64,
    pub cutoff_seq: u64,
    pub cutoffs: HashMap<u64, Cutoff>,
    pub cutoff_order: VecDeque<u64>,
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
    pub cutoff_waiting: usize,
    pub cutoff_completed: usize,
    pub cutoff_failed: usize,
    pub cutoff_last: Option<(u64, CutoffState)>,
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
            accept_count: 0,
            published_count: 0,
            cutoff_seq: 0,
            cutoffs: HashMap::new(),
            cutoff_order: VecDeque::new(),
        }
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
        self.accept_count += 1;
        let accept_seq = self.accept_count;
        self.inflight.insert(
            proposal.ticket().clone(),
            Flight {
                proposal: Arc::clone(&proposal),
                waiters: vec![waiter],
            },
        );
        self.queue.push_back(QueueItem::Entry(Queued {
            proposal,
            received,
            accept_seq,
        }));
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
            pending: 0,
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
            cutoff_waiting: 0,
            cutoff_completed: 0,
            cutoff_failed: 0,
            cutoff_last: None,
        };
        for item in &self.queue {
            let Queued {
                proposal, received, ..
            } = match item {
                QueueItem::Entry(entry) => entry,
                QueueItem::Barrier { .. } => continue,
            };
            snapshot.pending += 1;
            let age = now.saturating_duration_since(*received);
            snapshot.pending_bytes += proposal.encoded_len();
            match proposal.tier() {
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
        for cutoff in self.cutoffs.values() {
            match cutoff.state {
                CutoffState::Waiting => snapshot.cutoff_waiting += 1,
                CutoffState::Completed => snapshot.cutoff_completed += 1,
                CutoffState::Failed => snapshot.cutoff_failed += 1,
            }
        }
        snapshot.cutoff_last = self
            .cutoff_order
            .back()
            .and_then(|id| self.cutoffs.get(id))
            .map(|cutoff| (cutoff.id, cutoff.state));
        snapshot
    }

    /// Register a new cutoff at the current acceptance boundary.
    ///
    /// When `waiter` is provided (the blocking `CUTOFF` path), its channel
    /// receives the terminal outcome. A cutoff with no outstanding accepted
    /// transaction is born [`CutoffState::Completed`] and never installs a
    /// barrier or forces a write.
    pub fn register_cutoff(
        &mut self,
        waiter: Option<Sender<CutoffOutcome>>,
        watermark: u64,
        group: u64,
    ) -> CutoffReceipt {
        let id = self.cutoff_seq.checked_add(1).expect("cutoff id space");
        self.cutoff_seq = id;
        let boundary = self.accept_count;
        let outstanding = boundary.saturating_sub(self.published_count) as usize;
        let state = if self.fatal.is_some() {
            CutoffState::Failed
        } else if outstanding == 0 {
            CutoffState::Completed
        } else {
            CutoffState::Waiting
        };
        let mut cutoff = Cutoff {
            id,
            boundary,
            covered: outstanding,
            state,
            watermark: if state == CutoffState::Completed { watermark } else { 0 },
            group: if state == CutoffState::Completed { group } else { 0 },
            error: self.fatal.clone(),
            waiters: waiter.into_iter().collect(),
        };
        let receipt = cutoff.receipt();
        if state == CutoffState::Waiting {
            self.queue.push_back(QueueItem::Barrier { cutoff: id });
        } else {
            cutoff.deliver();
        }
        self.cutoffs.insert(id, cutoff);
        self.cutoff_order.push_back(id);
        self.retain_cutoffs();
        receipt
    }

    /// Keep at most [`CUTOFF_HISTORY_LIMIT`] terminal records, dropping the
    /// oldest completed/failed ones first. Waiting records are always retained.
    fn retain_cutoffs(&mut self) {
        while self.cutoff_order.len() > CUTOFF_HISTORY_LIMIT {
            let oldest = self.cutoff_order.front().copied();
            let evictable = oldest.is_some_and(|id| {
                self.cutoffs
                    .get(&id)
                    .is_some_and(|cutoff| cutoff.state != CutoffState::Waiting)
            });
            if !evictable {
                break;
            }
            let id = self.cutoff_order.pop_front().expect("order id");
            self.cutoffs.remove(&id);
        }
    }

    pub fn cutoff_receipt(&self, id: u64, current_watermark: u64, current_group: u64) -> Option<CutoffReceipt> {
        self.cutoffs.get(&id).map(|cutoff| {
            let mut receipt = cutoff.receipt();
            if receipt.state == CutoffState::Waiting {
                receipt.watermark = current_watermark;
                receipt.group = current_group;
            }
            receipt
        })
    }

    pub fn cutoff_receipts(&self, limit: usize, current_watermark: u64, current_group: u64) -> Vec<CutoffReceipt> {
        let ids: Vec<u64> = self
            .cutoff_order
            .iter()
            .rev()
            .take(limit.min(CUTOFF_HISTORY_LIMIT))
            .copied()
            .collect();
        ids.into_iter()
            .rev()
            .filter_map(|id| self.cutoff_receipt(id, current_watermark, current_group))
            .collect()
    }

    /// Advance the published accept-sequence prefix after a group was
    /// synchronized and published. Resolves every due cutoff and removes the
    /// barriers they own from the front of the queue. Returns whether anything
    /// changed (so the engine can wake the selection condvar).
    pub fn note_published(&mut self, last_accept: u64, watermark: u64, group: u64) -> bool {
        self.published_count = self.published_count.max(last_accept);
        let mut changed = false;
        for cutoff in self.cutoffs.values_mut() {
            if cutoff.state == CutoffState::Waiting && cutoff.boundary <= self.published_count {
                cutoff.state = CutoffState::Completed;
                cutoff.watermark = watermark;
                cutoff.group = group;
                changed = true;
                cutoff.deliver();
            }
        }
        while let Some(QueueItem::Barrier { cutoff: id }) = self.queue.front() {
            let settled = self
                .cutoffs
                .get(id)
                .is_some_and(|cutoff| cutoff.state != CutoffState::Waiting);
            if !settled {
                break;
            }
            self.queue.pop_front();
            changed = true;
        }
        changed
    }

    /// Mark every waiting cutoff failed with the fatal writer problem. The
    /// caller clears the queue stream (including remaining barriers) right
    /// after this call.
    pub fn fail_waiting_cutoffs(&mut self, reason: &str) -> bool {
        let mut changed = false;
        for cutoff in self.cutoffs.values_mut() {
            if cutoff.state == CutoffState::Waiting {
                cutoff.state = CutoffState::Failed;
                cutoff.error = Some(reason.to_owned());
                changed = true;
                cutoff.deliver();
            }
        }
        changed
    }

    pub fn selection(&self, now: Instant) -> Selection {
        // The first barrier delimits the oldest unresolved cutoff. Only the
        // entries ahead of it belong to the flush currently being forced;
        // transactions accepted after the cutoff wait behind the marker.
        let prefix_len = self
            .queue
            .iter()
            .position(|item| matches!(item, QueueItem::Barrier { .. }))
            .unwrap_or(self.queue.len());
        let Some(first) = self.queue.iter().take(prefix_len).find_map(|item| match item {
            QueueItem::Entry(entry) => Some(entry),
            QueueItem::Barrier { .. } => None,
        }) else {
            // No selectable entry ahead of the first barrier (empty stream or a
            // barrier at the front). The worker only calls selection between
            // batches, so a front barrier whose members were drained has just
            // been resolved by note_published; otherwise the active batch is
            // the one carrying the boundary and the worker is not here yet.
            return Selection::Empty;
        };
        let force_cutoff = self
            .cutoffs
            .values()
            .any(|cutoff| cutoff.state == CutoffState::Waiting);
        let policy = self.revision.policy;
        let mut deadline = first.received + policy.wait_for(first.proposal.tier());
        let mut bytes = GROUP_OVERHEAD;
        let mut count = 0;
        for item in self.queue.iter().take(prefix_len) {
            let entry = match item {
                QueueItem::Entry(entry) => entry,
                QueueItem::Barrier { .. } => break,
            };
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

        // A pending cutoff means its ordinary tickets must not keep waiting for
        // the coalescing window while the disk is idle: seal the whole fitting
        // prefix now. Shutdown and expired windows keep the old behaviour.
        if force_cutoff || self.closed || deadline <= now {
            Selection::Ready(count)
        } else {
            Selection::Until(deadline)
        }
    }

    /// Drain the front `count` entries selected by [`Queue::selection`]. The
    /// selected prefix never contains a barrier.
    pub fn drain_entries(&mut self, count: usize) -> Vec<Queued> {
        self.queue
            .drain(..count)
            .map(|item| match item {
                QueueItem::Entry(entry) => entry,
                QueueItem::Barrier { .. } => {
                    panic!("selection prefix crossed a cutoff barrier")
                }
            })
            .collect()
    }
}

#[cfg(test)]
mod cutoff_tests {
    use std::sync::mpsc::channel;

    use crate::model::{Operation, Policy, Proposal, Ticket, Tier};

    use super::*;

    fn proposal(ticket: &str) -> Arc<Proposal> {
        Arc::new(
            Proposal::new(
                Ticket::new(ticket).unwrap(),
                Tier::Ordinary,
                vec![Operation::Put {
                    key: b"k".to_vec(),
                    value: b"v".to_vec(),
                }],
            )
            .unwrap(),
        )
    }

    fn outcome_waiter() -> Waiter {
        let (reply, _receiver) = channel::<Outcome>();
        Waiter {
            tier: Tier::Ordinary,
            accepted: Instant::now(),
            reply,
        }
    }

    #[test]
    fn cutoff_barrier_resolves_after_publish_and_pops() {
        let mut queue = Queue::new(Policy::default());
        queue.insert(proposal("t1"), outcome_waiter());
        let (cutoff_tx, cutoff_rx) = channel::<CutoffOutcome>();

        let receipt = queue.register_cutoff(Some(cutoff_tx), 0, 0);
        assert_eq!(receipt.state, CutoffState::Waiting);
        assert_eq!(receipt.covered, 1);
        assert!(matches!(queue.queue.front(), Some(QueueItem::Entry(_))));

        // The default ordinary window is 28 ms; the waiting cutoff forces an
        // immediate Ready instead of an Until deadline.
        assert!(matches!(queue.selection(Instant::now()), Selection::Ready(1)));
        let selected = queue.drain_entries(1);
        assert_eq!(selected.len(), 1);

        assert!(queue.note_published(selected[0].accept_seq, 1, 1));
        let outcome = cutoff_rx.recv().unwrap();
        assert!(outcome.is_completed());
        assert!(queue.queue.front().is_none(), "completed barrier must be popped");
        assert_eq!(queue.cutoff_receipt(1, 1, 1).unwrap().state, CutoffState::Completed);
    }

    #[test]
    fn cutoff_failure_propagates_to_waiters() {
        let mut queue = Queue::new(Policy::default());
        queue.insert(proposal("t2"), outcome_waiter());
        let (cutoff_tx, cutoff_rx) = channel::<CutoffOutcome>();
        let receipt = queue.register_cutoff(Some(cutoff_tx), 0, 0);
        assert_eq!(receipt.state, CutoffState::Waiting);

        assert!(queue.fail_waiting_cutoffs("sync WAL: simulated I/O failure"));
        match cutoff_rx.recv().unwrap() {
            CutoffOutcome::Failed(receipt) => {
                assert_eq!(receipt.state, CutoffState::Failed);
                assert!(receipt.error.unwrap().contains("simulated I/O failure"));
            }
            CutoffOutcome::Completed(_) => panic!("cutoff must fail"),
        }
    }

    #[test]
    fn empty_boundary_cutoff_is_born_completed_without_barrier() {
        let mut queue = Queue::new(Policy::default());
        let receipt = queue.register_cutoff(None, 0, 0);
        assert_eq!(receipt.state, CutoffState::Completed);
        assert_eq!(receipt.covered, 0);
        assert!(queue.queue.is_empty());
    }

    #[test]
    fn later_entries_stay_behind_an_earlier_barrier() {
        let mut queue = Queue::new(Policy::default());
        queue.insert(proposal("before"), outcome_waiter());
        queue.register_cutoff(None, 0, 0); // id 1, barrier after `before`
        queue.insert(proposal("after"), outcome_waiter());
        queue.register_cutoff(None, 0, 0); // id 2, barrier after `after`

        // First selection sees only the `before` entry before barrier #1.
        assert!(matches!(queue.selection(Instant::now()), Selection::Ready(1)));
        let drained = queue.drain_entries(1);
        assert_eq!(drained[0].proposal.ticket().as_str(), "before");
        // Resolving cutoff #1 pops its barrier; `after` remains before barrier #2.
        assert!(queue.note_published(1, 1, 1));
        let front = queue.queue.front().expect("after entry remains");
        assert!(matches!(front, QueueItem::Entry(_)));
        assert!(matches!(queue.selection(Instant::now()), Selection::Ready(1)));
    }
}
