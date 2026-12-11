use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::net::SocketAddr;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use crate::model::{hex, Operation, Proposal, Ticket, Tier, MAX_OPERATIONS, MAX_VALUE_BYTES};
use crate::ops::Histogram;

use super::transport::{Commit, Peer};

pub(super) struct LoadConfig {
    address: SocketAddr,
    run_id: String,
    pub workers: usize,
    pub per_worker: usize,
    pub rush_every: usize,
    pub operations: usize,
    pub value_bytes: usize,
    pub interval_ms: u64,
    pub verify_every: usize,
    pub timeout_ms: u64,
    pub trace: bool,
}

impl LoadConfig {
    pub fn new(address: SocketAddr, run_id: String) -> Self {
        Self {
            address,
            run_id,
            workers: 4,
            per_worker: 20,
            rush_every: 5,
            operations: 1,
            value_bytes: 64,
            interval_ms: 0,
            verify_every: 10,
            timeout_ms: 30_000,
            trace: false,
        }
    }

    fn check(&self) -> Result<(), String> {
        if self.run_id.len() > 36 {
            return Err("run identifier may contain at most 36 bytes".into());
        }
        Ticket::new(self.run_id.as_str())?;
        if !(1..=32).contains(&self.workers) || !(1..=10_000).contains(&self.per_worker) {
            return Err("load supports 1–32 workers and 1–10000 commits per worker".into());
        }
        if self.rush_every > self.per_worker || self.verify_every > self.per_worker {
            return Err("rush and verification strides may not exceed commits per worker".into());
        }
        if !(1..=MAX_OPERATIONS).contains(&self.operations) || self.value_bytes > MAX_VALUE_BYTES {
            return Err("operation count or value length exceeds the transaction limits".into());
        }
        if self.interval_ms > 10_000 || !(1..=90_000).contains(&self.timeout_ms) {
            return Err("interval must be 0–10000 ms and peer timeout 1–90000 ms".into());
        }
        self.work_item(self.workers - 1, self.per_worker - 1)?;
        Ok(())
    }

    fn work_item(&self, worker: usize, step: usize) -> Result<Proposal, String> {
        let ticket = Ticket::new(format!("{}-{worker:02}-{step:05}", self.run_id))?;
        let phase = worker * self.per_worker + step + 1;
        let tier = if self.rush_every != 0 && phase % self.rush_every == 0 {
            Tier::Rush
        } else {
            Tier::Ordinary
        };
        let mut operations = Vec::with_capacity(self.operations);
        for index in 0..self.operations {
            let key = format!("{ticket}/{index:02}").into_bytes();
            let value = generated_value(&key, self.value_bytes);
            operations.push(Operation::Put { key, value });
        }
        Proposal::new(ticket, tier, operations)
    }
}

fn generated_value(key: &[u8], len: usize) -> Vec<u8> {
    let mut state = 0xa5ac_0138_ab37_d083u64;
    for &character in key {
        state ^= u64::from(character);
        state = state.wrapping_mul(0x100_0000_01b3);
    }
    (0..len)
        .map(|_| {
            state ^= state >> 12;
            state ^= state << 25;
            state ^= state >> 27;
            (state.wrapping_mul(0x2545_f491_4f6c_dd1d) >> 56) as u8
        })
        .collect()
}

pub(super) fn run(config: &LoadConfig, output: &mut impl Write) -> Result<(), String> {
    config.check()?;
    let (sender, receiver) = mpsc::sync_channel(config.workers * 4);
    let started = Instant::now();
    let mut report = Report::default();
    let mut problems = Vec::new();

    thread::scope(|scope| -> Result<(), String> {
        let start = Instant::now() + Duration::from_millis(40);
        for worker in 0..config.workers {
            let channel = sender.clone();
            thread::Builder::new()
                .name(format!("batchsill-load-{worker}"))
                .spawn_scoped(scope, move || {
                    if let Err(problem) = submit_worker(config, worker, start, &channel) {
                        let _ = channel.send(Event::Failed { worker, problem });
                    }
                })
                .map_err(|error| format!("start load worker: {error}"))?;
        }
        drop(sender);
        for event in receiver {
            match event {
                Event::Finished(sample) => {
                    if config.trace {
                        sample.print(output).map_err(|error| error.to_string())?;
                    }
                    report.record(sample);
                }
                Event::Failed { worker, problem } => {
                    problems.push(format!("worker {worker}: {problem}"))
                }
            }
        }
        Ok(())
    })?;

    report
        .print(
            output,
            started.elapsed(),
            config.workers * config.per_worker,
        )
        .map_err(|error| error.to_string())?;
    if let Some(problem) = report.issue {
        problems.push(problem);
    }
    if problems.is_empty() {
        Ok(())
    } else {
        Err(problems.join(" / "))
    }
}

fn submit_worker(
    config: &LoadConfig,
    worker: usize,
    start: Instant,
    output: &mpsc::SyncSender<Event>,
) -> Result<(), String> {
    let timeout = Duration::from_millis(config.timeout_ms);
    let mut peer = Peer::new(config.address, timeout)?;
    thread::sleep(start.saturating_duration_since(Instant::now()));
    for step in 0..config.per_worker {
        let proposal = config.work_item(worker, step)?;
        let request = encode(&proposal);
        let began = Instant::now();
        let commit = peer.submit(&request, proposal.ticket().as_str())?;
        let observed = began.elapsed();
        let verified = config.verify_every != 0 && (step + 1) % config.verify_every == 0;
        if verified {
            for operation in proposal.operations() {
                verify_read(&mut peer, operation, commit)?;
            }
        }
        output
            .send(Event::Finished(Sample {
                worker,
                step,
                ticket: proposal.ticket().clone(),
                tier: proposal.tier(),
                sent_us: began.saturating_duration_since(start).as_micros(),
                observed,
                commit,
                verified,
            }))
            .map_err(|_| "load observer disconnected")?;
        if config.interval_ms != 0 && step + 1 < config.per_worker {
            thread::sleep(Duration::from_millis(config.interval_ms));
        }
    }
    Ok(())
}

fn encode(proposal: &Proposal) -> String {
    let mut line = format!("SUBMIT\t{}\t{}", proposal.ticket(), proposal.tier().name());
    for operation in proposal.operations() {
        if let Some(value) = operation.value() {
            line.push_str(&format!("\tP:{}:{}", hex(operation.key()), hex(value)));
        }
    }
    line
}

fn verify_read(peer: &mut Peer, operation: &Operation, commit: Commit) -> Result<(), String> {
    let key = hex(operation.key());
    let result = peer.request(&format!("GET\tcurrent\t{key}"))?;
    let mut fields = result.header().split('\t');
    if fields.next() != Some("VALUE") {
        return Err(format!(
            "read-your-write failed for {key}: {}",
            result.header()
        ));
    }
    let water = fields.next().and_then(|value| value.parse::<u64>().ok());
    let seq = fields.next().and_then(|value| value.parse::<u64>().ok());
    if water.is_none_or(|value| value < commit.watermark)
        || seq != Some(commit.sequence)
        || fields.next() != operation.value().map(hex).as_deref()
        || fields.next().is_some()
    {
        return Err(format!(
            "read-your-write mismatch for {key} at commit {}",
            commit.sequence
        ));
    }
    Ok(())
}

enum Event {
    Finished(Sample),
    Failed { worker: usize, problem: String },
}

struct Sample {
    worker: usize,
    step: usize,
    ticket: Ticket,
    tier: Tier,
    sent_us: u128,
    observed: Duration,
    commit: Commit,
    verified: bool,
}

impl Sample {
    fn print(&self, writer: &mut impl Write) -> std::io::Result<()> {
        let digest = self
            .commit
            .digest
            .map_or_else(|| "-".to_string(), |digest| format!("{digest:016x}"));
        writeln!(
            writer,
            "RESULT\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{digest}",
            self.worker,
            self.step,
            self.ticket,
            self.tier.name(),
            self.sent_us,
            self.observed.as_micros(),
            self.commit.sequence,
            self.commit.group,
            self.commit.watermark,
            u8::from(self.commit.replay),
            u8::from(self.verified),
        )
    }
}

#[derive(Default)]
struct Report {
    histogram: [Histogram; 2],
    groups: BTreeMap<u64, GroupInterval>,
    distinct_sequences: BTreeSet<u64>,
    replayed: usize,
    checked: usize,
    issue: Option<String>,
}

#[derive(Clone, Copy)]
struct GroupInterval {
    watermark: u64,
    first_observed: u64,
    count: usize,
}

impl Report {
    fn record(&mut self, sample: Sample) {
        let commit = sample.commit;
        let group = self.groups.entry(commit.group).or_insert(GroupInterval {
            watermark: commit.watermark,
            first_observed: commit.sequence,
            count: 0,
        });
        group.count += 1;
        group.first_observed = group.first_observed.min(commit.sequence);
        if group.watermark != commit.watermark || !self.distinct_sequences.insert(commit.sequence) {
            self.issue
                .get_or_insert_with(|| format!("inconsistent receipt for {}", sample.ticket));
        }
        self.replayed += usize::from(commit.replay);
        self.checked += usize::from(sample.verified);
        self.histogram[sample.tier.wire() as usize].record(sample.observed);
    }

    fn print(
        &self,
        writer: &mut impl Write,
        elapsed: Duration,
        requested: usize,
    ) -> std::io::Result<()> {
        let mut previous_watermark = 0;
        for (group, interval) in &self.groups {
            if interval.first_observed <= previous_watermark {
                return Err(std::io::Error::other("receipt groups overlap"));
            }
            previous_watermark = interval.watermark;
            writeln!(
                writer,
                "OBSERVED_GROUP\t{group}\t{}\t{}\t{}",
                interval.first_observed, interval.watermark, interval.count,
            )?;
        }

        for tier in [Tier::Ordinary, Tier::Rush] {
            let summary = self.histogram[tier.wire() as usize].summary();
            writeln!(
                writer,
                "CLIENT_LATENCY\t{}\tcount={}\tp50_us={}\tp95_us={}\tp99_us={}\tmax_us={}\tmean_us={}",
                tier.name(), summary.count, summary.p50_us, summary.p95_us,
                summary.p99_us, summary.max_us, summary.mean_us,
            )?;
        }
        writeln!(
            writer,
            "LOAD\trequested={requested}\tobserved={}\tgroups={}\treplays={}\tread_checks={}\telapsed_us={}",
            self.distinct_sequences.len(), self.groups.len(), self.replayed,
            self.checked, elapsed.as_micros(),
        )?;
        writer.flush()
    }
}
