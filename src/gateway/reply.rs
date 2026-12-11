use std::io::{self, Write};

use crate::batching::{CutoffReceipt, Lookup, Outcome};
use crate::catalog::{Page, View};
use crate::model::{hex, Receipt};

pub(super) fn outcome(writer: &mut impl Write, outcome: Outcome) -> io::Result<()> {
    match outcome {
        Outcome::Committed { receipt, replay } => {
            let spelling = if replay { "REPLAY" } else { "COMMITTED" };
            receipt_row(writer, spelling, &receipt)
        }
        Outcome::Failed { reason, detail } => error(writer, reason.name(), &detail),
    }
}

/// Render one cutoff state row:
/// `CUTOFF id state watermark group covered detail`.
pub(super) fn cutoff(writer: &mut impl Write, receipt: &CutoffReceipt) -> io::Result<()> {
    let detail = receipt.error.as_deref().map_or_else(|| "-".to_owned(), literal);
    writeln!(
        writer,
        "CUTOFF\t{}\t{}\t{}\t{}\t{}\t{}",
        receipt.id,
        receipt.state.name(),
        receipt.watermark,
        receipt.group,
        receipt.covered,
        detail
    )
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
