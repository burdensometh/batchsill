use std::sync::Arc;

use crate::model::{unhex, Operation, Proposal, Ticket, Tier, MAX_KEY_BYTES, MAX_VALUE_BYTES};

/// One decoded group from a `STREAM ... END` reply block.
pub struct StreamedGroup {
    pub number: u64,
    pub first: u64,
    pub watermark: u64,
    pub proposals: Vec<Arc<Proposal>>,
}

/// Parses a complete BATCH/STREAM reply into ordered groups.
pub fn parse(rows: &[String]) -> Result<Vec<StreamedGroup>, String> {
    let mut groups = Vec::new();
    let mut index = 0usize;
    while index < rows.len() {
        let header = rows[index].split('\t').collect::<Vec<_>>();
        match header.first().copied() {
            Some("ERR") => return Err(rows[index].clone()),
            // Single-line acknowledgement and subscription confirmations carry
            // no group payload; the caller checks them separately.
            Some("ACKED" | "SUBSCRIBED") => {
                index += 1;
            }
            // The batch header announces how many groups follow.
            Some("BATCH") => {
                index += 1;
            }
            Some("STREAM") => {
                let (group, consumed) = parse_group(rows, index)?;
                groups.push(group);
                index = consumed;
            }
            other => return Err(format!("unexpected {other:?} row while reading stream")),
        }
    }
    Ok(groups)
}

fn parse_group(rows: &[String], start: usize) -> Result<(StreamedGroup, usize), String> {
    let header = rows[start].split('\t').collect::<Vec<_>>();
    let [_, number, first, watermark, txn_count] = header.as_slice() else {
        return Err("malformed STREAM header".into());
    };
    let number = number
        .parse()
        .map_err(|_| "invalid group number in STREAM header")?;
    let first = first
        .parse()
        .map_err(|_| "invalid first sequence in STREAM header")?;
    let watermark = watermark
        .parse()
        .map_err(|_| "invalid watermark in STREAM header")?;
    let txn_count = txn_count
        .parse::<usize>()
        .map_err(|_| "invalid transaction count in STREAM header")?;

    let mut proposals = Vec::with_capacity(txn_count);
    let mut row = start + 1;
    for _ in 0..txn_count {
        let txn = rows
            .get(row)
            .ok_or("STREAM ended before all transactions were listed")?
            .split('\t')
            .collect::<Vec<_>>();
        let [_, ticket, tier, sequence, op_count] = txn.as_slice() else {
            return Err("malformed TXN row in STREAM".into());
        };
        let sequence: u64 = sequence
            .parse()
            .map_err(|_| "invalid sequence in TXN row")?;
        if sequence != first + proposals.len() as u64 {
            return Err("transaction sequence in STREAM is not contiguous".into());
        }
        let op_count = op_count
            .parse::<usize>()
            .map_err(|_| "invalid operation count in TXN row")?;
        let mut operations = Vec::with_capacity(op_count);
        for _ in 0..op_count {
            row += 1;
            let op = rows
                .get(row)
                .ok_or("STREAM ended before all operations were listed")?
                .split('\t')
                .collect::<Vec<_>>();
            match op.as_slice() {
                [_, "P", key, value] => operations.push(Operation::Put {
                    key: unhex(key, MAX_KEY_BYTES)?,
                    value: unhex(value, MAX_VALUE_BYTES)?,
                }),
                [_, "D", key] => operations.push(Operation::Delete {
                    key: unhex(key, MAX_KEY_BYTES)?,
                }),
                _ => return Err("malformed OP row in STREAM".into()),
            }
        }
        let tier: Tier = tier.parse()?;
        proposals.push(Arc::new(Proposal::new(
            Ticket::new(*ticket)?,
            tier,
            operations,
        )?));
        row += 1;
    }
    if rows.get(row).map(String::as_str) != Some("END") {
        return Err("STREAM group is missing its END row".into());
    }
    Ok((
        StreamedGroup {
            number,
            first,
            watermark,
            proposals,
        },
        row + 1,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(text: &str) -> String {
        text.to_owned()
    }

    #[test]
    fn parses_empty_batch_and_grouped_stream() {
        let empty = vec![row("BATCH\t0")];
        assert!(parse(&empty).unwrap().is_empty());

        let reply = vec![
            row("BATCH\t2"),
            row("STREAM\t7\t7\t7\t1"),
            row("TXN\tt-7\tordinary\t7\t2"),
            row("OP\tP\t6b01\t7631"),
            row("OP\tD\t6b02"),
            row("END"),
            row("STREAM\t8\t8\t9\t2"),
            row("TXN\tt-8a\trush\t8\t1"),
            row("OP\tP\t6b03\t7633"),
            row("TXN\tt-8b\tordinary\t9\t1"),
            row("OP\tD\t6b03"),
            row("END"),
        ];
        let groups = parse(&reply).unwrap();
        assert_eq!(groups.len(), 2);
        assert_eq!((groups[0].number, groups[0].first, groups[0].watermark), (7, 7, 7));
        assert_eq!(groups[0].proposals[0].operations().len(), 2);
        assert_eq!(groups[1].proposals.len(), 2);
        assert_eq!(groups[1].proposals[1].ticket().as_str(), "t-8b");
    }

    #[test]
    fn rejects_non_contiguous_sequence_and_dangling_group() {
        let gap = vec![
            row("BATCH\t1"),
            row("STREAM\t3\t3\t3\t1"),
            row("TXN\tt\tordinary\t9\t1"),
            row("OP\tD\t6b01"),
            row("END"),
        ];
        assert!(parse(&gap).is_err());

        let dangling = vec![
            row("BATCH\t1"),
            row("STREAM\t3\t3\t3\t1"),
            row("TXN\tt\tordinary\t3\t1"),
            row("OP\tD\t6b01"),
        ];
        assert!(parse(&dangling).is_err());
    }

    #[test]
    fn ignores_confirmation_rows_but_propagates_errors() {
        let confirm = vec![row("ACKED\tname\t4"), row("SUBSCRIBED\tname\t4")];
        assert!(parse(&confirm).unwrap().is_empty());

        let error = vec![row("ERR\tACK\tunknown subscription name")];
        assert!(parse(&error).is_err());
    }
}
