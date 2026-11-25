use std::collections::HashSet;
use std::io::Write;
use std::path::Path;

use crate::journal::{self, GroupLocation, Recovery, Tail};
use crate::model::{hex, unhex, Group, Ticket, MAX_KEY_BYTES};

#[derive(Default)]
pub(super) struct Filter {
    pub from: Option<u64>,
    pub through: Option<u64>,
    pub ticket: Option<Ticket>,
    pub key: Option<Vec<u8>>,
    pub values: bool,
    pub offset: Option<u64>,
    pub summary: bool,
}

impl Filter {
    fn validate(&self) -> Result<(), String> {
        if self.from == Some(0) || self.through == Some(0) {
            return Err("group numbers begin at 1".into());
        }
        if let (Some(start), Some(last)) = (self.from, self.through) {
            if start > last {
                return Err("start group must precede or equal end group".into());
            }
        }
        if self.summary && (self.values || self.has_selector()) {
            return Err("--summary cannot be combined with selections or value output".into());
        }
        Ok(())
    }

    fn has_selector(&self) -> bool {
        self.from.is_some()
            || self.through.is_some()
            || self.ticket.is_some()
            || self.key.is_some()
            || self.offset.is_some()
    }

    fn covers_group(&self, number: u64, location: GroupLocation) -> bool {
        !self.summary
            && self.from.is_none_or(|from| number >= from)
            && self.through.is_none_or(|through| number <= through)
            && self
                .offset
                .is_none_or(|offset| location.start <= offset && offset < location.end)
    }
}

pub(super) fn print(root: &Path, filter: &Filter, writer: &mut impl Write) -> Result<(), String> {
    filter.validate()?;
    let mut seen = HashSet::new();
    let mut totals = Totals::default();
    let recovery = journal::inspect(root, |group, location| {
        for entry in group.entries() {
            if !seen.insert(entry.proposal.ticket().clone()) {
                return Err(format!(
                    "committed ticket {} appears twice",
                    entry.proposal.ticket()
                ));
            }
            totals.transactions += 1;
            totals.operations += entry.proposal.operations().len() as u64;
        }
        if filter.covers_group(group.number(), location) {
            print_group(writer, group, location, filter, &mut totals)
                .map_err(|error| error.to_string())?;
        }
        Ok(())
    })?;
    print_summary(writer, recovery, &totals).map_err(|error| error.to_string())?;
    if filter.offset.is_some() && totals.selected_groups == 0 {
        return Err("selected offset does not lie inside a complete group".into());
    }
    if (filter.ticket.is_some() || filter.key.is_some()) && totals.selected_transactions == 0 {
        return Err("no transactions match the selection".into());
    }
    Ok(())
}

#[derive(Default)]
struct Totals {
    transactions: u64,
    operations: u64,
    selected_groups: u64,
    selected_transactions: u64,
}

fn print_group(
    output: &mut impl Write,
    group: &Group,
    location: GroupLocation,
    filter: &Filter,
    totals: &mut Totals,
) -> std::io::Result<()> {
    let mut group_written = false;
    for entry in group.entries() {
        let proposal = &entry.proposal;
        if filter
            .ticket
            .as_ref()
            .is_some_and(|selected| selected != proposal.ticket())
        {
            continue;
        }
        if filter.key.as_ref().is_some_and(|key| {
            !proposal
                .operations()
                .iter()
                .any(|operation| operation.key() == key.as_slice())
        }) {
            continue;
        }
        if !group_written {
            writeln!(
                output,
                "FRAME\t{}\t{}\t{}\t{}\t{}\t{}",
                group.number(),
                group.first(),
                group.watermark(),
                location.start,
                location.end,
                group.entries().len(),
            )?;
            totals.selected_groups += 1;
            group_written = true;
        }
        writeln!(
            output,
            "TX\t{}\t{}\t{}\t{}",
            entry.sequence,
            proposal.ticket(),
            proposal.tier().name(),
            proposal.operations().len(),
        )?;
        totals.selected_transactions += 1;
        for operation in proposal.operations() {
            let key = hex(operation.key());
            match operation.value() {
                Some(value) if filter.values => {
                    writeln!(output, "PUT\t{key}\t{}\t{}", value.len(), hex(value))?
                }
                Some(value) => writeln!(output, "PUT\t{key}\t{}", value.len())?,
                None => writeln!(output, "DELETE\t{key}")?,
            }
        }
    }
    Ok(())
}

fn print_summary(
    output: &mut impl Write,
    recovery: Recovery,
    totals: &Totals,
) -> std::io::Result<()> {
    match recovery.tail {
        Tail::Clean => {}
        Tail::ShortHeader { start, bytes } => {
            writeln!(output, "TAIL\tshort_header\t{start}\t{bytes}")?
        }
        Tail::ShortFrame {
            start,
            bytes,
            expected,
        } => {
            writeln!(output, "TAIL\tshort_frame\t{start}\t{bytes}\t{expected}")?;
        }
    }
    writeln!(
        output,
        "SUMMARY\tgroups={}\twatermark={}\tend={}\tscanned={}\ttail={}\ttransactions={}\toperations={}\tselected_groups={}\tselected_transactions={}",
        recovery.groups, recovery.watermark, recovery.end, recovery.scanned_len, recovery.tail.name(),
        totals.transactions, totals.operations, totals.selected_groups, totals.selected_transactions,
    )?;
    output.flush()
}

pub(super) fn parse_key(raw: &str) -> Result<Vec<u8>, String> {
    let key = unhex(raw, MAX_KEY_BYTES)?;
    if key.is_empty() {
        return Err("key may not be empty".into());
    }
    Ok(key)
}
