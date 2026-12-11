use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::io::{BufReader, Write};
use std::path::{Path, PathBuf};

use crate::gateway::read_line;
use crate::journal::{self, GroupLocation, Recovery};
use crate::model::{Committed, Group, Receipt, Ticket, Tier};

const MAX_INPUT_LINE: usize = 4 * 1024;
const MAX_ENTRIES: usize = 1_000_000;

#[derive(Default)]
pub(super) struct AuditConfig {
    pub inputs: Vec<PathBuf>,
    pub from_group: u64,
    pub strict: bool,
    pub details: bool,
}

#[derive(Clone)]
struct Evidence {
    coordinate: Coordinate,
    original_tier: Option<Tier>,
    digest: Option<u64>,
    source: Option<Origin>,
    count: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Coordinate {
    sequence: u64,
    group: u64,
    watermark: u64,
}

#[derive(Clone)]
struct Origin {
    path: PathBuf,
    line: u64,
}

impl std::fmt::Display for Origin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}:{}", self.path.display(), self.line)
    }
}

impl From<&Receipt> for Coordinate {
    fn from(value: &Receipt) -> Self {
        Self {
            sequence: value.sequence,
            group: value.group,
            watermark: value.watermark,
        }
    }
}

struct Observations {
    tickets: HashMap<Ticket, Evidence>,
    confirmed_sequences: HashMap<u64, Ticket>,
    foreign_rows: u64,
}

impl Observations {
    fn read(config: &AuditConfig) -> Result<Self, String> {
        if config.inputs.is_empty() {
            return Err("audit requires at least one --receipts input".into());
        }
        let mut evidence = Self {
            tickets: HashMap::new(),
            confirmed_sequences: HashMap::new(),
            foreign_rows: 0,
        };
        for path in &config.inputs {
            evidence.add_file(path)?;
        }
        if evidence.tickets.is_empty() {
            return Err("none of the input files contains a committed receipt".into());
        }
        Ok(evidence)
    }

    fn add_file(&mut self, path: &Path) -> Result<(), String> {
        let file = File::open(path)
            .map_err(|error| format!("open receipts {}: {error}", path.display()))?;
        let mut input = BufReader::new(file);
        let mut buffer = Vec::new();
        let mut line = 0u64;
        loop {
            let origin = Origin {
                path: path.to_path_buf(),
                line: line + 1,
            };
            if !read_line(&mut input, &mut buffer, MAX_INPUT_LINE)
                .map_err(|error| at(&origin, error))?
            {
                break;
            }
            line += 1;
            let raw = std::str::from_utf8(&buffer).map_err(|error| at(&origin, error))?;
            if let Some((ticket, evidence)) = parse(raw).map_err(|error| at(&origin, error))? {
                self.record(ticket, evidence, origin)?;
            } else if !raw.is_empty() && !raw.starts_with('#') {
                self.foreign_rows += 1;
            }
        }
        Ok(())
    }

    fn record(
        &mut self,
        ticket: Ticket,
        mut evidence: Evidence,
        origin: Origin,
    ) -> Result<(), String> {
        if let Some(previous) = self.tickets.get_mut(&ticket) {
            if evidence.coordinate != previous.coordinate {
                return Err(at(
                    &origin,
                    format_args!(
                        "{ticket} disagrees with its earlier receipt at {}",
                        previous.source.as_ref().expect("receipt origin"),
                    ),
                ));
            }
            if let Some(tier) = evidence.original_tier {
                if previous.original_tier.is_some_and(|old| old != tier) {
                    return Err(at(
                        &origin,
                        format_args!("original tier disagrees for {ticket}"),
                    ));
                }
                previous.original_tier = Some(tier);
            }
            if let Some(digest) = evidence.digest {
                if previous.digest.is_some_and(|old| old != digest) {
                    return Err(at(
                        &origin,
                        format_args!("content digest disagrees for {ticket}"),
                    ));
                }
                previous.digest = Some(digest);
            }
            previous.count += 1;
        } else {
            if self.tickets.len() == MAX_ENTRIES {
                return Err(at(&origin, "receipt inventory exceeds the audit limit"));
            }
            let sequence = evidence.coordinate.sequence;
            if let Some(conflict) = self.confirmed_sequences.get(&sequence) {
                return Err(at(
                    &origin,
                    format_args!("{ticket} and {conflict} share sequence {sequence}"),
                ));
            }
            self.confirmed_sequences.insert(sequence, ticket.clone());
            evidence.source = Some(origin);
            self.tickets.insert(ticket, evidence);
        }
        Ok(())
    }
}

fn at(origin: &Origin, problem: impl std::fmt::Display) -> String {
    format!("{origin}: {problem}")
}

fn parse(raw: &str) -> Result<Option<(Ticket, Evidence)>, String> {
    let first = raw.split('\t').next().unwrap_or_default();
    if !matches!(first, "COMMITTED" | "REPLAY" | "RESULT") {
        return Ok(None);
    }
    let row: Vec<_> = raw.split('\t').collect();
    let (ticket, original_tier, seq, group, water, digest) = match row.as_slice() {
        ["COMMITTED" | "REPLAY", ticket, tier, seq, group, water, rest @ ..] => {
            let digest = digest_field(rest)?;
            (
                *ticket,
                Some(tier.parse::<Tier>()?),
                *seq,
                *group,
                *water,
                digest,
            )
        }
        ["RESULT", worker, step, ticket, tier, sent, elapsed, seq, group, water, replay, verified, rest @ ..] =>
        {
            decimal::<u32>(worker, "worker")?;
            decimal::<u32>(step, "step")?;
            decimal::<u128>(sent, "sent time")?;
            decimal::<u128>(elapsed, "elapsed time")?;
            flag(verified)?;
            let tier = tier.parse::<Tier>()?;
            let original = (!flag(replay)?).then_some(tier);
            let digest = digest_field(rest)?;
            (*ticket, original, *seq, *group, *water, digest)
        }
        _ => return Err("receipt row has the wrong number of fields".into()),
    };
    let coordinate = Coordinate {
        sequence: decimal(seq, "sequence")?,
        group: decimal(group, "group")?,
        watermark: decimal(water, "watermark")?,
    };
    if coordinate.sequence == 0
        || coordinate.group == 0
        || coordinate.watermark < coordinate.sequence
    {
        return Err("receipt has impossible coordinates".into());
    }
    Ok(Some((
        Ticket::new(ticket)?,
        Evidence {
            coordinate,
            original_tier,
            digest,
            source: None,
            count: 1,
        },
    )))
}

/// Receipts written by older versions end after the watermark field and carry
/// no content evidence; a dash marks a trace row whose server omitted the
/// digest. Both reconcile by coordinates only.
fn digest_field(rest: &[&str]) -> Result<Option<u64>, String> {
    match rest {
        [] | ["-"] => Ok(None),
        [raw] => crate::model::parse_content_digest(raw).map(Some),
        _ => Err("receipt row has the wrong number of fields".into()),
    }
}

fn flag(value: &str) -> Result<bool, String> {
    match value {
        "0" => Ok(false),
        "1" => Ok(true),
        _ => Err("expected a 0 or 1 flag".into()),
    }
}

fn decimal<T: std::str::FromStr>(value: &str, label: &str) -> Result<T, String> {
    if value.is_empty() || !value.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!("invalid decimal {label}"));
    }
    value
        .parse()
        .map_err(|_| format!("invalid decimal {label}"))
}

pub(super) fn run(root: &Path, config: &AuditConfig, out: &mut impl Write) -> Result<(), String> {
    let evidence = Observations::read(config)?;
    let mut audit = Audit {
        evidence,
        counters: Totals::default(),
        wrong: Vec::new(),
        config,
        out,
    };
    let mut durable = std::collections::HashSet::new();
    let recovery = journal::inspect(root, |group, location| {
        for entry in group.entries() {
            if !durable.insert(entry.proposal.ticket().clone()) {
                return Err(format!(
                    "WAL contains repeated ticket {}",
                    entry.proposal.ticket()
                ));
            }
        }
        audit
            .visit(group, location)
            .map_err(|error| error.to_string())
    })?;
    audit.finish(recovery)
}

struct Audit<'a, W> {
    evidence: Observations,
    counters: Totals,
    wrong: Vec<(Ticket, GroupLocation, Evidence)>,
    config: &'a AuditConfig,
    out: &'a mut W,
}

#[derive(Default)]
struct Totals {
    groups: u64,
    confirmed: u64,
    unverified: u64,
    unobserved: u64,
    invalid: u64,
    ignored: u64,
    duplicate_rows: u64,
}

impl<W: Write> Audit<'_, W> {
    fn visit(&mut self, group: &Group, location: GroupLocation) -> std::io::Result<()> {
        if group.number() >= self.config.from_group {
            self.counters.groups += 1;
        }
        let previous_confirmed = self.counters.confirmed;
        let previous_unverified = self.counters.unverified;
        let previous_unknown = self.counters.unobserved;
        let previous_invalid = self.counters.invalid;
        for entry in group.entries() {
            self.transaction(group, entry, location)?;
        }
        if self.config.details && group.number() >= self.config.from_group {
            writeln!(
                self.out,
                "GROUP_AUDIT\t{}\t{}\t{}\tconfirmed={}\tunobserved={}\tinvalid={}\tunverified={}",
                group.number(),
                location.start,
                location.end,
                self.counters.confirmed - previous_confirmed,
                self.counters.unobserved - previous_unknown,
                self.counters.invalid - previous_invalid,
                self.counters.unverified - previous_unverified,
            )?;
        }
        Ok(())
    }

    fn transaction(
        &mut self,
        group: &Group,
        entry: &Committed,
        location: GroupLocation,
    ) -> std::io::Result<()> {
        let ticket = entry.proposal.ticket();
        let observed = self.evidence.tickets.remove(ticket);
        if group.number() < self.config.from_group
            && observed
                .as_ref()
                .is_none_or(|record| record.coordinate.group < self.config.from_group)
        {
            self.counters.ignored += u64::from(observed.is_some());
            return Ok(());
        }

        let Some(observed) = observed else {
            self.counters.unobserved += 1;
            if self.config.details {
                writeln!(
                    self.out,
                    "UNOBSERVED\t{ticket}\t{}\t{}",
                    group.number(),
                    entry.sequence
                )?;
            }
            return Ok(());
        };
        self.counters.duplicate_rows += observed.count.saturating_sub(1) as u64;
        let receipt = Receipt::for_entry(group, entry);
        let actual = Coordinate::from(&receipt);
        let coordinates_match = actual == observed.coordinate
            && observed
                .original_tier
                .is_none_or(|tier| tier == entry.proposal.tier());
        let content_match = observed
            .digest
            .is_none_or(|digest| digest == receipt.digest);
        if coordinates_match && content_match {
            self.counters.confirmed += 1;
            self.counters.unverified += u64::from(observed.digest.is_none());
            if self.config.details {
                let content = if observed.digest.is_some() {
                    "verified"
                } else {
                    "unverified"
                };
                writeln!(
                    self.out,
                    "MATCH\t{ticket}\t{}\t{}\t{}\t{}\tcontent={content}",
                    group.number(),
                    actual.sequence,
                    group.watermark(),
                    entry.proposal.tier().name(),
                )?;
            }
        } else {
            self.counters.invalid += 1;
            let observed_digest = observed
                .digest
                .map_or_else(|| "-".to_string(), |digest| format!("{digest:016x}"));
            writeln!(
                self.out,
                "DIFFERENT\t{ticket}\tjournal={}@{}:{}:{}\tobserved={}@{}:{}\tjournal_digest={:016x}\tobserved_digest={observed_digest}",
                actual.sequence,
                actual.group,
                actual.watermark,
                entry.proposal.tier().name(),
                observed.coordinate.sequence,
                observed.coordinate.group,
                observed.coordinate.watermark,
                receipt.digest,
            )?;
            self.wrong.push((ticket.clone(), location, observed));
        }
        Ok(())
    }

    fn finish(self, recovery: Recovery) -> Result<(), String> {
        let Self {
            evidence,
            mut counters,
            wrong,
            config,
            out,
        } = self;
        let mut missing = BTreeMap::new();
        for (ticket, observed) in evidence.tickets {
            if observed.coordinate.group >= config.from_group {
                missing.insert(ticket, observed);
            } else {
                counters.ignored += 1;
            }
        }
        for (ticket, observed) in &missing {
            let origin = observed.source.as_ref().expect("receipt origin");
            writeln!(
                out,
                "MISSING_RECEIPT\t{ticket}\t{}\t{}\t{}",
                observed.coordinate.sequence, observed.coordinate.group, origin,
            )
            .map_err(io_problem)?;
        }
        for (ticket, location, observed) in wrong {
            let origin = observed.source.as_ref().expect("receipt origin");
            writeln!(
                out,
                "DIFFERENT_SOURCE\t{ticket}\t{}\t{origin}",
                location.start
            )
            .map_err(io_problem)?;
        }
        writeln!(
            out,
            "AUDIT\tgroups={}\tconfirmed={}\tunobserved={}\tinvalid={}\tmissing={}\tduplicates={}\tignored={}\tunrelated_rows={}\twatermark={}\ttail={}\ttail_bytes={}\tunverified={}",
            counters.groups, counters.confirmed, counters.unobserved, counters.invalid, missing.len(),
            counters.duplicate_rows, counters.ignored, evidence.foreign_rows,
            recovery.watermark, recovery.tail.name(), recovery.tail.discarded_bytes(),
            counters.unverified,
        ).map_err(io_problem)?;
        out.flush().map_err(io_problem)?;
        if !missing.is_empty() || counters.invalid != 0 {
            Err("at least one captured successful receipt disagrees with the disk journal".into())
        } else if config.strict
            && (counters.unobserved != 0 || recovery.tail.discarded_bytes() != 0)
        {
            Err(
                "strict audit requires an observed receipt per committed ticket and a clean tail"
                    .into(),
            )
        } else {
            Ok(())
        }
    }
}

fn io_problem(error: std::io::Error) -> String {
    format!("write receipt audit: {error}")
}
