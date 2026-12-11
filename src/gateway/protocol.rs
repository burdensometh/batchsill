use std::time::Duration;

use crate::catalog::Range;
use crate::model::{
    unhex, Operation, Policy, Proposal, Ticket, MAX_KEY_BYTES, MAX_OPERATIONS, MAX_VALUE_BYTES,
};
use crate::ops::Fault;

pub(super) enum Request {
    Ping,
    Put(Proposal),
    Ticket(Ticket),
    Get { source: Source, key: Vec<u8> },
    Page { source: Source, range: Range },
    Pin,
    Unpin,
    Status,
    Metrics,
    Groups { after: u64, limit: usize },
    Recovery,
    Policy,
    SetPolicy { expected: u64, policy: Policy },
    Fault,
    Arm { fault: Fault, hold: Duration },
    Release { generation: u64 },
    Cutoff,
    CutoffBegin,
    CutoffQuery { id: u64 },
    Cutoffs { limit: usize },
    Quit,
}

#[derive(Clone, Copy)]
pub(super) enum Source {
    Current,
    Pinned,
}

impl Source {
    fn parse(value: &str) -> Result<Self, String> {
        match value {
            "current" => Ok(Self::Current),
            "pinned" => Ok(Self::Pinned),
            _ => Err("read source must be current or pinned".into()),
        }
    }
}

impl Request {
    pub fn parse(raw: &[u8]) -> Result<Self, String> {
        if !raw
            .iter()
            .all(|&byte| byte == b'\t' || (b' '..=b'~').contains(&byte))
        {
            return Err("command must be printable ASCII with tab separators".into());
        }
        let text = std::str::from_utf8(raw).expect("ASCII is UTF-8");
        let mut fields = Columns(text.split('\t'));
        let command = fields.field("command")?;
        let result = match command {
            "PING" => Self::Ping,
            "SUBMIT" => return parse_proposal(fields).map(Self::Put),
            "TICKET" => Self::Ticket(Ticket::new(fields.field("ticket")?)?),
            "GET" => Self::Get {
                source: Source::parse(fields.field("source")?)?,
                key: key(fields.field("key")?)?,
            },
            "PAGE" => Self::Page {
                source: Source::parse(fields.field("source")?)?,
                range: Range::new(
                    optional_key(fields.field("lower")?)?,
                    optional_key(fields.field("upper")?)?,
                    optional_key(fields.field("after")?)?,
                    fields.number("limit")?,
                )?,
            },
            "PIN" => Self::Pin,
            "UNPIN" => Self::Unpin,
            "STATUS" => Self::Status,
            "METRICS" => Self::Metrics,
            "GROUPS" => {
                let after = fields.number("after")?;
                let limit = fields.number("limit")?;
                if !(1..=128).contains(&limit) {
                    return Err("group history limit must be 1–128".into());
                }
                Self::Groups { after, limit }
            }
            "RECOVERY" => Self::Recovery,
            "POLICY" => Self::Policy,
            "SET_POLICY" => Self::SetPolicy {
                expected: fields.number("expected generation")?,
                policy: Policy {
                    ordinary_wait_ms: fields.number("ordinary window in ms")?,
                    rush_wait_ms: fields.number("rush window in ms")?,
                    group_items: fields.number("group cap")?,
                    group_bytes: fields.number("group byte cap")?,
                }
                .validate()?,
            },
            "FAULT" => Self::Fault,
            "ARM" => {
                let fault = match fields.field("phase")? {
                    "before_write" => Fault::BeforeWrite,
                    "partial" => Fault::Split {
                        byte: fields.number("prefix byte count")?,
                    },
                    "before_sync" => Fault::BeforeSync,
                    "after_sync" => Fault::AfterSync,
                    _ => {
                        return Err(
                            "phase must be before_write, partial, before_sync or after_sync".into(),
                        )
                    }
                };
                let hold = Duration::from_millis(fields.number("hold in ms")?);
                Self::Arm { fault, hold }
            }
            "RELEASE" => Self::Release {
                generation: fields.number("fault generation")?,
            },
            "CUTOFF" | "BARRIER" | "CHECKPOINT" | "DRAIN" => parse_cutoff(&mut fields)?,
            "CUTOFF_BEGIN" | "BARRIER_BEGIN" | "CHECKPOINT_BEGIN" => Self::CutoffBegin,
            "CUTOFFS" | "BARRIERS" | "CHECKPOINTS" => {
                let limit = match fields.0.next() {
                    None => 32,
                    Some(raw) => decimal_field(raw, "cutoff history limit")?,
                };
                if !(1..=128).contains(&limit) {
                    return Err("cutoff history limit must be 1–128".into());
                }
                Self::Cutoffs { limit }
            }
            "QUIT" => Self::Quit,
            _ => return Err(format!("unknown command {command}")),
        };
        fields.end()?;
        Ok(result)
    }
}

fn parse_cutoff(fields: &mut Columns<'_>) -> Result<Request, String> {
    match fields.0.next() {
        None => Ok(Request::Cutoff),
        Some(raw) if raw.eq_ignore_ascii_case("begin") || raw == "now" => {
            Ok(Request::CutoffBegin)
        }
        Some(raw) => Ok(Request::CutoffQuery {
            id: decimal_field(raw, "cutoff id")?,
        }),
    }
}

fn decimal_field<T: std::str::FromStr>(raw: &str, label: &str) -> Result<T, String> {
    if !raw.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(format!("{label} must be decimal"));
    }
    raw.parse().map_err(|_| format!("invalid {label}"))
}

fn parse_proposal(mut fields: Columns<'_>) -> Result<Proposal, String> {
    let ticket = Ticket::new(fields.field("ticket")?)?;
    let tier = fields.field("tier")?.parse()?;
    let mut operations = Vec::new();
    for token in fields.0 {
        if operations.len() >= MAX_OPERATIONS {
            return Err(format!(
                "transaction cannot exceed {MAX_OPERATIONS} operations"
            ));
        }
        let mut parts = token.split(':');
        let operation = parts.next().unwrap_or_default();
        let key = key(parts.next().ok_or("operation is missing a key")?)?;
        let operation = match operation {
            "P" => Operation::Put {
                key,
                value: unhex(
                    parts.next().ok_or("put is missing a value")?,
                    MAX_VALUE_BYTES,
                )?,
            },
            "D" => Operation::Delete { key },
            _ => return Err("operation must be P:key:value or D:key".into()),
        };
        if parts.next().is_some() {
            return Err("unexpected field in mutation".into());
        }
        operations.push(operation);
    }
    Proposal::new(ticket, tier, operations)
}

fn key(text: &str) -> Result<Vec<u8>, String> {
    let key = unhex(text, MAX_KEY_BYTES)?;
    if key.is_empty() {
        return Err("a key cannot be empty".into());
    }
    Ok(key)
}

fn optional_key(text: &str) -> Result<Option<Vec<u8>>, String> {
    if text == "-" {
        Ok(None)
    } else {
        key(text).map(Some)
    }
}

struct Columns<'a>(std::str::Split<'a, char>);

impl<'a> Columns<'a> {
    fn field(&mut self, label: &str) -> Result<&'a str, String> {
        self.0
            .next()
            .filter(|field| !field.is_empty())
            .ok_or_else(|| format!("missing {label}"))
    }

    fn number<T: std::str::FromStr>(&mut self, label: &str) -> Result<T, String> {
        let raw = self.field(label)?;
        if !raw.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(format!("{label} must be decimal"));
        }
        raw.parse().map_err(|_| format!("invalid {label}"))
    }

    fn end(&mut self) -> Result<(), String> {
        if self.0.next().is_some() {
            Err("too many request fields".into())
        } else {
            Ok(())
        }
    }
}
