use std::collections::HashSet;
use std::time::Instant;

use crate::journal::{Journal, JournalEvent};
use crate::model::{Group, Receipt, Ticket, Tier};
use crate::ops::{FailPoint, Fault, Gate, GroupTrace, Stage};

use super::engine::{Engine, Failure, Outcome};
use super::queue::{Queued, Selection};

struct Batch {
    revision: u64,
    selected: Vec<Queued>,
    dispatched: Instant,
}

/// Owns the journal while the writer runs. On a clean shutdown or a fatal I/O
/// failure the journal is handed back so the same process can reopen it without
/// releasing the file descriptor or the writer lock.
pub(super) fn run(engine: &Engine, journal: Journal) -> Journal {
    let mut journal = journal;
    while let Some(batch) = select(engine) {
        if let Err(problem) = commit(engine, &mut journal, &batch) {
            reject_remaining(engine, &batch, problem);
            break;
        }
    }
    journal
}

fn select(engine: &Engine) -> Option<Batch> {
    let mut queue = engine.queue.lock().expect("queue lock");
    loop {
        let now = Instant::now();
        match queue.selection(now) {
            Selection::Empty if queue.closed => return None,
            Selection::Empty => {
                queue = engine.changed.wait(queue).expect("commit queue wait");
            }
            Selection::Until(deadline) => {
                let (next, _) = engine
                    .changed
                    .wait_timeout(queue, deadline.saturating_duration_since(now))
                    .expect("timed queue wait");
                queue = next;
            }
            Selection::Ready(count) => {
                debug_assert!(count > 0, "policy always fits one legal transaction");
                return Some(Batch {
                    revision: queue.revision.generation,
                    selected: queue.queue.drain(..count).collect(),
                    dispatched: now,
                });
            }
        }
    }
}

fn commit(engine: &Engine, journal: &mut Journal, batch: &Batch) -> Result<(), String> {
    let view = engine.catalog.view();
    let number = view
        .group()
        .checked_add(1)
        .ok_or("group number space exhausted")?;
    let first = view
        .watermark()
        .checked_add(1)
        .ok_or("sequence space exhausted")?;
    let proposals = batch
        .selected
        .iter()
        .map(|entry| entry.proposal.clone())
        .collect();
    let group = Group::new(number, first, proposals)?;
    let rush = batch
        .selected
        .iter()
        .filter(|entry| entry.proposal.tier() == Tier::Rush)
        .count();
    engine.monitor.begin(GroupTrace {
        group: number,
        first,
        watermark: group.watermark(),
        revision: batch.revision,
        ordinary: batch.selected.len() - rush,
        rush,
        stage: Stage::Selecting,
        offset: 0,
    });
    for queued in &batch.selected {
        engine.monitor.dispatched(
            queued.proposal.tier(),
            batch.dispatched.saturating_duration_since(queued.received),
        );
    }

    let gate = engine.faults.consume(number);
    let cut = gate.and_then(|gate| gate.fault.cut());
    let fail_point = gate.and_then(|gate| gate.fault.fail_point());
    if let Some(gate) = gate {
        if gate.fault == Fault::FailSync {
            journal.fail_next_sync("synthetic WAL synchronization failure");
        }
    }
    if matches!(fail_point, Some(FailPoint::Write)) {
        engine.monitor.phase(Stage::Writing, view.watermark());
        if let Some(gate) = gate {
            engine.faults.finish(gate);
        }
        engine.monitor.abandoned(false);
        return Err("synthetic write failure before any frame byte".into());
    }
    let mut syncing = false;
    let append = journal.append(&group, cut, |event| {
        syncing = matches!(event, JournalEvent::BeforeSync { .. });
        match event {
            JournalEvent::BeforeWrite { location } => {
                engine.monitor.phase(Stage::Writing, location.start);
                stop_at(engine, gate, Fault::BeforeWrite, location.start);
            }
            JournalEvent::PrefixWritten { offset } => {
                engine.monitor.phase(Stage::Partial, offset);
                if let Some(gate) = gate {
                    engine.faults.pause(gate, offset);
                }
                engine.monitor.phase(Stage::Writing, offset);
            }
            JournalEvent::BeforeSync { location } => {
                engine.monitor.phase(Stage::Syncing, location.end);
                stop_at(engine, gate, Fault::BeforeSync, location.end);
            }
            JournalEvent::Synced { location, elapsed } => {
                engine.monitor.synced(
                    group.watermark(),
                    usize::try_from(location.end - location.start).expect("one bounded frame"),
                    elapsed,
                    location.end,
                );
                stop_at(engine, gate, Fault::AfterSync, location.end);
            }
        }
    });
    if let Some(gate) = gate {
        engine.faults.finish(gate);
    }
    let append = append.inspect_err(|_| engine.monitor.abandoned(syncing))?;

    engine
        .catalog
        .publish(&group)
        .inspect_err(|_| engine.monitor.abandoned(false))?;
    engine.monitor.published(
        append.location,
        append.bytes,
        append.sync_elapsed,
        batch.dispatched.elapsed(),
    );
    complete(engine, &group);
    Ok(())
}

fn stop_at(engine: &Engine, gate: Option<Gate>, point: Fault, offset: u64) {
    if let Some(gate) = gate.filter(|gate| gate.fault == point) {
        engine.faults.pause(gate, offset);
    }
}

fn complete(engine: &Engine, group: &Group) {
    let mut queue = engine.queue.lock().expect("queue lock");
    for entry in group.entries() {
        let Some(flight) = queue.remove(entry.proposal.ticket()) else {
            continue;
        };
        let receipt = Receipt::for_entry(group, entry);
        for (index, waiter) in flight.waiters.into_iter().enumerate() {
            let replay = index != 0;
            if replay {
                engine
                    .monitor
                    .replayed(waiter.tier, waiter.accepted.elapsed());
            } else {
                engine
                    .monitor
                    .committed(waiter.tier, waiter.accepted.elapsed());
            }
            let _ = waiter.reply.send(Outcome::Committed {
                receipt: receipt.clone(),
                replay,
            });
        }
    }
}

fn reject_remaining(engine: &Engine, batch: &Batch, problem: String) {
    let mut queue = engine.queue.lock().expect("queue lock");
    queue.closed = true;
    queue.fatal = Some(problem.clone());
    let selected: HashSet<&Ticket> = batch
        .selected
        .iter()
        .map(|entry| entry.proposal.ticket())
        .collect();
    queue.queue.clear();
    for (ticket, flight) in queue.inflight.drain() {
        for waiter in flight.waiters {
            let outcome = if selected.contains(&ticket) {
                engine.monitor.unknown(waiter.tier);
                Failure::Unknown.outcome(problem.clone())
            } else {
                engine.monitor.rejected(waiter.tier);
                Failure::Aborted.outcome("writer stopped before starting this transaction")
            };
            let _ = waiter.reply.send(outcome);
        }
    }
    queue.seats = 0;
    queue.bytes = 0;
}
