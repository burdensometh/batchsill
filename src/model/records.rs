use std::collections::BTreeSet;
use std::fmt;
use std::str::FromStr;

pub const MAX_TICKET_BYTES: usize = 64;
pub const MAX_KEY_BYTES: usize = 256;
pub const MAX_VALUE_BYTES: usize = 16 * 1024;
pub const MAX_OPERATIONS: usize = 32;
pub const MAX_TRANSACTION_BYTES: usize = 64 * 1024;
pub const MAX_GROUP_ITEMS: usize = 128;
pub const MAX_GROUP_BYTES: usize = 1024 * 1024;
pub const MIN_GROUP_BYTES: usize = MAX_TRANSACTION_BYTES + 56;

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct Ticket(String);

impl Ticket {
    pub fn new(value: impl Into<String>) -> Result<Self, String> {
        let value = value.into();
        if value.is_empty()
            || value.len() > MAX_TICKET_BYTES
            || !value
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        {
            return Err(
                "ticket must contain 1–64 ASCII letters, digits, dots, dashes or underscores"
                    .into(),
            );
        }
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for Ticket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Tier {
    Ordinary,
    Rush,
}

impl Tier {
    pub fn wire(self) -> u8 {
        match self {
            Self::Ordinary => 0,
            Self::Rush => 1,
        }
    }

    pub fn from_wire(code: u8) -> Result<Self, String> {
        match code {
            0 => Ok(Self::Ordinary),
            1 => Ok(Self::Rush),
            _ => Err(format!("unrecognized tier byte {code}")),
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Ordinary => "ordinary",
            Self::Rush => "rush",
        }
    }
}

impl FromStr for Tier {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "ordinary" => Ok(Self::Ordinary),
            "rush" => Ok(Self::Rush),
            _ => Err("tier must be ordinary or rush".into()),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Operation {
    Put { key: Vec<u8>, value: Vec<u8> },
    Delete { key: Vec<u8> },
}

impl Operation {
    pub fn key(&self) -> &[u8] {
        match self {
            Self::Put { key, .. } | Self::Delete { key } => key,
        }
    }

    pub fn value(&self) -> Option<&[u8]> {
        match self {
            Self::Put { value, .. } => Some(value),
            Self::Delete { .. } => None,
        }
    }

    pub fn encoded_len(&self) -> usize {
        7 + self.key().len() + self.value().map_or(0, <[u8]>::len)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Proposal {
    ticket: Ticket,
    tier: Tier,
    operations: Vec<Operation>,
    encoded_len: usize,
}

impl Proposal {
    pub fn new(ticket: Ticket, tier: Tier, operations: Vec<Operation>) -> Result<Self, String> {
        if !(1..=MAX_OPERATIONS).contains(&operations.len()) {
            return Err(format!(
                "transaction must contain 1–{MAX_OPERATIONS} operations"
            ));
        }

        let mut keys = BTreeSet::new();
        let mut encoded_len = 5 + ticket.as_str().len();
        for operation in &operations {
            let key = operation.key();
            if key.is_empty() || key.len() > MAX_KEY_BYTES {
                return Err(format!("key length must be 1–{MAX_KEY_BYTES} bytes"));
            }
            if !keys.insert(key) {
                return Err("a transaction can only mutate a key once".into());
            }
            if operation
                .value()
                .is_some_and(|value| value.len() > MAX_VALUE_BYTES)
            {
                return Err(format!("value exceeds {MAX_VALUE_BYTES} bytes"));
            }
            encoded_len += operation.encoded_len();
            if encoded_len > MAX_TRANSACTION_BYTES {
                return Err(format!(
                    "transaction exceeds {MAX_TRANSACTION_BYTES} encoded bytes"
                ));
            }
        }

        Ok(Self {
            ticket,
            tier,
            operations,
            encoded_len,
        })
    }

    pub fn ticket(&self) -> &Ticket {
        &self.ticket
    }

    pub fn tier(&self) -> Tier {
        self.tier
    }

    pub fn operations(&self) -> &[Operation] {
        &self.operations
    }

    pub fn encoded_len(&self) -> usize {
        self.encoded_len
    }

    pub fn same_mutations(&self, other: &Self) -> bool {
        self.operations == other.operations
    }

    /// Content digest over the ordered mutation list.
    ///
    /// FNV-1a 64-bit over a canonical framing: the u16 operation count, then
    /// per operation a kind byte (delete 0, put 1), the u16 key length and key
    /// bytes, and for puts the u32 value length and value bytes. An empty put
    /// and a delete hash differently, and operation order is significant. The
    /// ticket and tier are excluded; receipts carry them as separate fields.
    /// The digest depends only on the mutations, so a store reopened from a
    /// full copy recomputes the identical value.
    pub fn content_digest(&self) -> u64 {
        const OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
        const PRIME: u64 = 0x0000_0100_0000_01b3;
        let mut hash = OFFSET;
        let mut feed = |bytes: &[u8]| {
            for &byte in bytes {
                hash = (hash ^ u64::from(byte)).wrapping_mul(PRIME);
            }
        };
        feed(&(self.operations.len() as u16).to_le_bytes());
        for operation in &self.operations {
            let key = operation.key();
            feed(&[u8::from(operation.value().is_some())]);
            feed(&(key.len() as u16).to_le_bytes());
            feed(key);
            if let Some(value) = operation.value() {
                feed(&(value.len() as u32).to_le_bytes());
                feed(value);
            }
        }
        hash
    }
}

/// Parses the 16-digit hexadecimal content digest carried by a receipt row.
pub fn parse_content_digest(raw: &str) -> Result<u64, String> {
    if raw.len() != 16 || !raw.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err("invalid content digest in receipt".into());
    }
    u64::from_str_radix(raw, 16).map_err(|_| "invalid content digest in receipt".into())
}

#[derive(Clone, Debug)]
pub struct Committed {
    pub sequence: u64,
    pub proposal: std::sync::Arc<Proposal>,
}

#[derive(Clone, Debug)]
pub struct Group {
    number: u64,
    entries: Vec<Committed>,
}

impl Group {
    pub fn new(
        number: u64,
        first: u64,
        proposals: Vec<std::sync::Arc<Proposal>>,
    ) -> Result<Self, String> {
        if number == 0 || first == 0 || !(1..=MAX_GROUP_ITEMS).contains(&proposals.len()) {
            return Err("invalid group number, first sequence or entry count".into());
        }
        first
            .checked_add((proposals.len() - 1) as u64)
            .ok_or("sequence space exhausted")?;
        let mut tickets = BTreeSet::new();
        let mut entries = Vec::with_capacity(proposals.len());
        for (index, proposal) in proposals.into_iter().enumerate() {
            if !tickets.insert(proposal.ticket().clone()) {
                return Err("ticket repeated within a group".into());
            }
            entries.push(Committed {
                sequence: first + index as u64,
                proposal,
            });
        }
        Ok(Self { number, entries })
    }

    pub fn number(&self) -> u64 {
        self.number
    }

    pub fn first(&self) -> u64 {
        self.entries[0].sequence
    }

    pub fn watermark(&self) -> u64 {
        self.entries[self.entries.len() - 1].sequence
    }

    pub fn entries(&self) -> &[Committed] {
        &self.entries
    }

    pub fn payload_len(&self) -> usize {
        self.entries
            .iter()
            .map(|entry| entry.proposal.encoded_len())
            .sum()
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Receipt {
    pub ticket: Ticket,
    pub tier: Tier,
    pub sequence: u64,
    pub group: u64,
    pub watermark: u64,
    pub digest: u64,
}

impl Receipt {
    pub fn for_entry(group: &Group, entry: &Committed) -> Self {
        Self {
            ticket: entry.proposal.ticket().clone(),
            tier: entry.proposal.tier(),
            sequence: entry.sequence,
            group: group.number(),
            watermark: group.watermark(),
            digest: entry.proposal.content_digest(),
        }
    }
}
