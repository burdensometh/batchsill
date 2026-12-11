use std::io::{self, Write};

use crate::batching::Engine;
use crate::model::Revision;
use crate::ops::{Quantiles, TierSnapshot};

use super::reply::literal;

pub(super) fn status(writer: &mut impl Write, engine: &Engine) -> io::Result<()> {
    let queue = engine.queue_snapshot();
    let monitor = engine.monitor().snapshot();
    let size = engine.catalog().size();
    let (stage, group, offset) = monitor.live.map_or(("-", 0, 0), |trace| {
        (trace.stage.name(), trace.group, trace.offset)
    });
    let mode = if queue.fatal.is_some() {
        "failed"
    } else if queue.closed {
        "closed"
    } else {
        "open"
    };
    let cutoff_last = queue
        .cutoff_last
        .map_or_else(|| "-".to_owned(), |(id, state)| format!("{id}:{}", state.name()));
    writeln!(
        writer,
        "STATUS\tpid={}\tuptime_ms={}\tmode={mode}\tgroup={}\twatermark={}\tdurable={}\tstage={stage}\tactive_group={group}\toffset={offset}\tqueued={}\tq_ordinary={}\tq_rush={}\toldest_ordinary_us={}\toldest_rush_us={}\twaiters={}\tinflight={}\tqueued_bytes={}\tresident_bytes={}\tpins={}\tkeys={}\ttickets={}\tsyncs={}\tpolicy={}\tcutoff_waiting={}\tcutoff_completed={}\tcutoff_failed={}\tcutoff_last={cutoff_last}",
        std::process::id(),
        monitor.uptime.as_millis(),
        size.group,
        size.watermark,
        monitor.last_durable,
        queue.pending,
        queue.ordinary,
        queue.rush,
        queue.ordinary_oldest.as_micros(),
        queue.rush_oldest.as_micros(),
        queue.seated,
        queue.unique,
        queue.pending_bytes,
        queue.resident_bytes,
        engine.catalog().active_pins(),
        size.keys,
        size.tickets,
        monitor.sync_calls,
        queue.revision.generation,
        queue.cutoff_waiting,
        queue.cutoff_completed,
        queue.cutoff_failed,
    )
}

pub(super) fn metrics(writer: &mut impl Write, engine: &Engine) -> io::Result<()> {
    let monitor = engine.monitor().snapshot();
    let config = engine.limits();
    writeln!(writer, "METRICS\tpid={}", std::process::id())?;
    writeln!(
        writer,
        "LIMITS\tseats={}\tresident_bytes={}\tpins={}",
        config.seats,
        config.backlog_bytes,
        engine.catalog().pin_limit(),
    )?;
    tier(writer, "ordinary", monitor.ordinary)?;
    tier(writer, "rush", monitor.rush)?;
    writeln!(
        writer,
        "DISK\tsyncs={}\tsync_errors={}\tsynced_bytes={}\tdurable={}\tpublished={}",
        monitor.sync_calls,
        monitor.sync_failures,
        monitor.written_bytes,
        monitor.last_durable,
        monitor.published,
    )?;
    distribution(writer, "disk", "fsync", monitor.sync_latency)?;
    if let Some(error) = engine.queue_snapshot().fatal {
        writeln!(writer, "FAILED\t{}", literal(&error))?;
    }
    writeln!(writer, "END")
}

fn tier(writer: &mut impl Write, label: &str, counters: TierSnapshot) -> io::Result<()> {
    writeln!(
        writer,
        "TIER\t{label}\taccepted={}\tcommitted={}\treplayed={}\trejected={}\tunknown={}",
        counters.accepted,
        counters.committed,
        counters.replayed,
        counters.rejected,
        counters.unknown,
    )?;
    distribution(writer, label, "dispatch", counters.dispatch)?;
    distribution(writer, label, "completion", counters.completion)
}

fn distribution(
    writer: &mut impl Write,
    label: &str,
    event: &str,
    summary: Quantiles,
) -> io::Result<()> {
    writeln!(
        writer, "LATENCY\t{label}\t{event}\tcount={}\tp50_us={}\tp95_us={}\tp99_us={}\tmax_us={}\tmean_us={}",
        summary.count, summary.p50_us, summary.p95_us, summary.p99_us,
        summary.max_us, summary.mean_us,
    )
}

pub(super) fn groups(
    writer: &mut impl Write,
    engine: &Engine,
    after: u64,
    limit: usize,
) -> io::Result<()> {
    let (earliest, groups) = engine.monitor().samples(after, limit);
    let first = earliest.map_or_else(|| "-".to_owned(), |number| number.to_string());
    let lost = earliest.is_some_and(|number| number.saturating_sub(1) > after);
    writeln!(
        writer,
        "GROUPS\tfirst={first}\twindow_gap={}\tcount={}",
        u8::from(lost),
        groups.len()
    )?;
    for group in groups {
        let trace = group.trace;
        writeln!(
            writer,
            "GROUP\tnumber={}\tfirst={}\twatermark={}\tordinary={}\trush={}\trevision={}\tstart={}\tend={}\tbytes={}\tsync_us={}\tpublish_us={}",
            trace.group, trace.first, trace.watermark, trace.ordinary, trace.rush, trace.revision,
            group.location.start, group.location.end, group.bytes, group.sync_time.as_micros(),
            group.publication_time.as_micros(),
        )?;
    }
    writeln!(writer, "END")
}

pub(super) fn cutoffs(
    writer: &mut impl Write,
    engine: &Engine,
    limit: usize,
) -> io::Result<()> {
    let records = engine.cutoff_records(limit);
    writeln!(writer, "CUTOFFS\tcount={}", records.len())?;
    for record in &records {
        super::reply::cutoff(writer, record)?;
    }
    writeln!(writer, "END")
}

pub(super) fn policy(writer: &mut impl Write, revision: Revision) -> io::Result<()> {
    let policy = revision.policy;
    writeln!(
        writer,
        "POLICY\tgeneration={}\tordinary_ms={}\trush_ms={}\titems={}\tbytes={}",
        revision.generation,
        policy.ordinary_wait_ms,
        policy.rush_wait_ms,
        policy.group_items,
        policy.group_bytes,
    )
}

pub(super) fn recovery(writer: &mut impl Write, engine: &Engine) -> io::Result<()> {
    let state = engine.monitor().snapshot().recovery;
    writeln!(
        writer,
        "RECOVERY\tgroups={}\twatermark={}\tend={}\tscanned={}\ttail={}\tdiscarded={}",
        state.groups,
        state.watermark,
        state.end,
        state.scanned_len,
        state.tail.name(),
        state.tail.discarded_bytes(),
    )
}

pub(super) fn fault(writer: &mut impl Write, engine: &Engine) -> io::Result<()> {
    let (armed, marker) = engine.faults().observed();
    if let Some(marker) = marker {
        writeln!(
            writer,
            "FAULT\t{}\t{}\t{}\t{}\t{}",
            if marker.paused { "paused" } else { "selected" },
            marker.gate.generation,
            marker.gate.fault.name(),
            marker.group,
            marker.offset,
        )
    } else if let Some(gate) = armed {
        writeln!(
            writer,
            "FAULT\tarmed\t{}\t{}",
            gate.generation,
            gate.fault.name()
        )
    } else {
        writeln!(
            writer,
            "FAULT\t{}",
            if engine.faults().enabled() {
                "idle"
            } else {
                "disabled"
            }
        )
    }
}
