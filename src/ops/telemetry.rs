use std::collections::VecDeque;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use crate::journal::{GroupLocation, Recovery};
use crate::model::Tier;

use super::{Histogram, Quantiles};

const SAMPLE_LIMIT: usize = 128;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Stage {
    Selecting,
    Writing,
    Partial,
    Syncing,
    Durable,
}

impl Stage {
    pub fn name(self) -> &'static str {
        match self {
            Self::Selecting => "selecting",
            Self::Writing => "writing",
            Self::Partial => "partial",
            Self::Syncing => "syncing",
            Self::Durable => "durable",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct GroupTrace {
    pub group: u64,
    pub first: u64,
    pub watermark: u64,
    pub revision: u64,
    pub ordinary: usize,
    pub rush: usize,
    pub stage: Stage,
    pub offset: u64,
}

#[derive(Clone, Debug)]
pub struct GroupSample {
    pub trace: GroupTrace,
    pub location: GroupLocation,
    pub bytes: usize,
    pub sync_time: Duration,
    pub publication_time: Duration,
}

#[derive(Clone, Debug, Default)]
pub struct TierCounters {
    accepted: u64,
    replayed: u64,
    committed: u64,
    rejected: u64,
    unknown: u64,
    dispatch: Histogram,
    completion: Histogram,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct TierSnapshot {
    pub accepted: u64,
    pub replayed: u64,
    pub committed: u64,
    pub rejected: u64,
    pub unknown: u64,
    pub dispatch: Quantiles,
    pub completion: Quantiles,
}

impl TierCounters {
    fn snapshot(&self) -> TierSnapshot {
        TierSnapshot {
            accepted: self.accepted,
            replayed: self.replayed,
            committed: self.committed,
            rejected: self.rejected,
            unknown: self.unknown,
            dispatch: self.dispatch.summary(),
            completion: self.completion.summary(),
        }
    }
}

struct State {
    tiers: [TierCounters; 2],
    written_bytes: u64,
    sync_calls: u64,
    sync_failures: u64,
    sync_latency: Histogram,
    live: Option<GroupTrace>,
    last_durable: u64,
    published: u64,
    groups: VecDeque<GroupSample>,
}

pub struct Monitor {
    state: Mutex<State>,
    started: Instant,
    recovery: Mutex<Recovery>,
}

#[derive(Clone, Debug)]
pub struct MonitorSnapshot {
    pub uptime: Duration,
    pub recovery: Recovery,
    pub ordinary: TierSnapshot,
    pub rush: TierSnapshot,
    pub written_bytes: u64,
    pub sync_calls: u64,
    pub sync_failures: u64,
    pub sync_latency: Quantiles,
    pub live: Option<GroupTrace>,
    pub last_durable: u64,
    pub published: u64,
}

impl Monitor {
    pub fn new(recovery: Recovery) -> Self {
        Self {
            state: Mutex::new(State {
                tiers: std::array::from_fn(|_| TierCounters::default()),
                written_bytes: 0,
                sync_calls: 0,
                sync_failures: 0,
                sync_latency: Histogram::default(),
                live: None,
                last_durable: recovery.watermark,
                published: recovery.watermark,
                groups: VecDeque::with_capacity(SAMPLE_LIMIT),
            }),
            started: Instant::now(),
            recovery: Mutex::new(recovery),
        }
    }

    pub fn accepted(&self, tier: Tier) {
        self.state.lock().expect("monitor lock").tiers[tier.wire() as usize].accepted += 1;
    }

    pub fn replayed(&self, tier: Tier, total: Duration) {
        let mut state = self.state.lock().expect("monitor lock");
        let counters = &mut state.tiers[tier.wire() as usize];
        counters.replayed += 1;
        counters.completion.record(total);
    }

    pub fn rejected(&self, tier: Tier) {
        self.state.lock().expect("monitor lock").tiers[tier.wire() as usize].rejected += 1;
    }

    pub fn unknown(&self, tier: Tier) {
        self.state.lock().expect("monitor lock").tiers[tier.wire() as usize].unknown += 1;
    }

    pub fn dispatched(&self, tier: Tier, waiting: Duration) {
        self.state.lock().expect("monitor lock").tiers[tier.wire() as usize]
            .dispatch
            .record(waiting);
    }

    pub fn committed(&self, tier: Tier, total: Duration) {
        let mut state = self.state.lock().expect("monitor lock");
        let counters = &mut state.tiers[tier.wire() as usize];
        counters.committed += 1;
        counters.completion.record(total);
    }

    pub fn begin(&self, trace: GroupTrace) {
        self.state.lock().expect("monitor lock").live = Some(trace);
    }

    pub fn phase(&self, stage: Stage, offset: u64) {
        if let Some(trace) = self.state.lock().expect("monitor lock").live.as_mut() {
            trace.stage = stage;
            trace.offset = offset;
        }
    }

    pub fn synced(&self, watermark: u64, bytes: usize, elapsed: Duration, offset: u64) {
        let mut state = self.state.lock().expect("monitor lock");
        state.sync_calls += 1;
        state.written_bytes += bytes as u64;
        state.last_durable = watermark;
        state.sync_latency.record(elapsed);
        if let Some(trace) = state.live.as_mut() {
            trace.stage = Stage::Durable;
            trace.offset = offset;
        }
    }

    pub fn abandoned(&self, sync_failed: bool) {
        let mut state = self.state.lock().expect("monitor lock");
        state.sync_failures += u64::from(sync_failed);
        state.live = None;
    }

    /// Adopt the coordinates from an in-process WAL recovery. Counters stay
    /// cumulative for the lifetime of the process; the recovery block now
    /// describes the retained WAL after the discarded tail.
    pub fn reopening(&self, recovery: Recovery) {
        let mut state = self.state.lock().expect("monitor lock");
        state.live = None;
        state.last_durable = recovery.watermark;
        *self.recovery.lock().expect("recovery lock") = recovery;
    }

    pub fn published(
        &self,
        location: GroupLocation,
        bytes: usize,
        sync_time: Duration,
        publication_time: Duration,
    ) {
        let mut state = self.state.lock().expect("monitor lock");
        if let Some(trace) = state.live.take() {
            if state.groups.len() >= SAMPLE_LIMIT {
                state.groups.pop_front();
            }
            state.published = trace.watermark;
            state.groups.push_back(GroupSample {
                trace,
                location,
                bytes,
                sync_time,
                publication_time,
            });
        }
    }

    pub fn snapshot(&self) -> MonitorSnapshot {
        let state = self.state.lock().expect("monitor lock");
        MonitorSnapshot {
            uptime: self.started.elapsed(),
            recovery: self.recovery.lock().expect("recovery lock").clone(),
            ordinary: state.tiers[0].snapshot(),
            rush: state.tiers[1].snapshot(),
            written_bytes: state.written_bytes,
            sync_calls: state.sync_calls,
            sync_failures: state.sync_failures,
            sync_latency: state.sync_latency.summary(),
            live: state.live,
            last_durable: state.last_durable,
            published: state.published,
        }
    }

    pub fn samples(&self, after: u64, limit: usize) -> (Option<u64>, Vec<GroupSample>) {
        let state = self.state.lock().expect("monitor lock");
        let earliest = state.groups.front().map(|sample| sample.trace.group);
        let records = state
            .groups
            .iter()
            .filter(|sample| sample.trace.group > after)
            .take(limit.min(SAMPLE_LIMIT))
            .cloned()
            .collect();
        (earliest, records)
    }
}
