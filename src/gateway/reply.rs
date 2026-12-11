use std::io::{self, Write};

use crate::batching::{Lookup, Outcome};
use crate::catalog::{Page, View};
use crate::model::{hex, Group, Receipt};

pub(super) fn outcome(writer: &mut impl Write, outcome: Outcome) -> io::Result<()> {
    match outcome {
        Outcome::Committed { receipt, replay } => {
            let spelling = if replay { "REPLAY" } else { "COMMITTED" };
            receipt_row(writer, spelling, &receipt)
        }
        Outcome::Failed { reason, detail } => error(writer, reason.name(), &detail),
    }
}

pub(super) fn lookup(writer: &mut impl Write, lookup: Lookup) -> io::Result<()> {
    match lookup {
        Lookup::Committed(record) => receipt_row(writer, "COMMITTED", &record.receipt),
        Lookup::Pending => writeln!(writer, "TICKET\tpending"),
        Lookup::Indeterminate => writeln!(writer, "TICKET\tindeterminate"),
        Lookup::Absent => writeln!(writer, "TICKET\tabsent"),
    }
}

fn receipt_row(writer: &mut impl Write, tag: &str, receipt: &Receipt) -> io::Result<()> {
    writeln!(
        writer,
        "{tag}\t{}\t{}\t{}\t{}\t{}",
        receipt.ticket,
        receipt.tier.name(),
        receipt.sequence,
        receipt.group,
        receipt.watermark,
    )
}

pub(super) fn read(writer: &mut impl Write, view: &View, key: &[u8]) -> io::Result<()> {
    if let Some(value) = view.get(key) {
        writeln!(
            writer,
            "VALUE\t{}\t{}\t{}",
            view.watermark(),
            value.sequence,
            hex(&value.bytes),
        )
    } else {
        writeln!(writer, "MISSING\t{}", view.watermark())
    }
}

pub(super) fn page(writer: &mut impl Write, page: Page) -> io::Result<()> {
    let after = page
        .after
        .as_ref()
        .map_or_else(|| "-".to_string(), |value| hex(value));
    writeln!(
        writer,
        "PAGE\t{}\t{}\t{after}",
        page.watermark,
        page.entries.len()
    )?;
    for entry in page.entries {
        writeln!(
            writer,
            "ENTRY\t{}\t{}\t{}",
            hex(&entry.key),
            entry.value.sequence,
            hex(&entry.value.bytes),
        )?;
    }
    writeln!(writer, "END")
}

/// Streams published groups as the original puts and deletes. The leading
/// `BATCH` row tells the client exactly how many `STREAM ... END` groups follow,
/// so a zero-count pull is a single line and no socket probing is needed to
/// find the reply boundary.
pub(super) fn stream(writer: &mut impl Write, groups: &[&Group]) -> io::Result<()> {
    writeln!(writer, "BATCH\t{}", groups.len())?;
    for group in groups {
        writeln!(
            writer,
            "STREAM\t{}\t{}\t{}\t{}",
            group.number(),
            group.first(),
            group.watermark(),
            group.entries().len()
        )?;
        for entry in group.entries() {
            let proposal = &entry.proposal;
            writeln!(
                writer,
                "TXN\t{}\t{}\t{}\t{}",
                proposal.ticket(),
                proposal.tier().name(),
                entry.sequence,
                proposal.operations().len()
            )?;
            for operation in proposal.operations() {
                match operation {
                    crate::model::Operation::Put { key, value } => {
                        writeln!(writer, "OP\tP\t{}\t{}", hex(key), hex(value))?;
                    }
                    crate::model::Operation::Delete { key } => {
                        writeln!(writer, "OP\tD\t{}", hex(key))?;
                    }
                }
            }
        }
        writeln!(writer, "END")?;
    }
    Ok(())
}

pub(super) fn error(writer: &mut impl Write, code: &str, message: &str) -> io::Result<()> {
    writeln!(writer, "ERR\t{code}\t{}", literal(message))
}

pub(super) fn literal(message: &str) -> String {
    message
        .chars()
        .take(400)
        .map(|character| {
            if character.is_control() {
                ' '
            } else {
                character
            }
        })
        .collect()
}
