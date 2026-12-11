use std::sync::Arc;

use crate::model::{
    Group, Operation, Proposal, Ticket, Tier, MAX_GROUP_BYTES, MAX_GROUP_ITEMS, MAX_KEY_BYTES,
    MAX_OPERATIONS, MAX_TICKET_BYTES, MAX_VALUE_BYTES,
};

const FILE_MAGIC: &[u8; 8] = b"BATSILL1";
const GROUP_MAGIC: &[u8; 4] = b"BSG1";
const TRAILER_MAGIC: &[u8; 4] = b"BSE1";

pub const FILE_HEADER_BYTES: usize = 16;
pub const GROUP_HEADER_BYTES: usize = 32;
pub const GROUP_TRAILER_BYTES: usize = 24;
pub const GROUP_OVERHEAD: usize = GROUP_HEADER_BYTES + GROUP_TRAILER_BYTES;

#[derive(Clone, Copy, Debug)]
pub struct Header {
    pub number: u64,
    pub first: u64,
    pub count: usize,
    pub payload_len: usize,
}

impl Header {
    pub fn frame_len(self) -> usize {
        GROUP_OVERHEAD + self.payload_len
    }
}

/// Encodes a group into one complete journal frame.
pub fn encode(group: &Group) -> Result<Vec<u8>, String> {
    encode_frame(group)
}

/// Validates one complete frame (header, payload and trailer) and decodes the
/// group it carries. Used both by the writer's own recovery and by downstream
/// replica journals that persist the identical wire bytes.
pub fn decode_frame(
    raw_header: &[u8; GROUP_HEADER_BYTES],
    payload: &[u8],
    trailer: &[u8; GROUP_TRAILER_BYTES],
) -> Result<Group, String> {
    let header = check_group_header(raw_header)?;
    decode(header, payload, trailer)
}

pub(super) fn file_header() -> [u8; FILE_HEADER_BYTES] {
    let mut result = [0; FILE_HEADER_BYTES];
    result[..8].copy_from_slice(FILE_MAGIC);
    result[8..12].copy_from_slice(&1u32.to_le_bytes());
    let crc = checksum(&result[..12]);
    result[12..].copy_from_slice(&crc.to_le_bytes());
    result
}

pub(super) fn check_file_header(bytes: &[u8; FILE_HEADER_BYTES]) -> Result<(), String> {
    if &bytes[..8] != FILE_MAGIC {
        return Err("unrecognized Batchsill file signature".into());
    }
    let version = u32_at(bytes, 8);
    if version != 1 {
        return Err(format!("unsupported WAL version {version}"));
    }
    if checksum(&bytes[..12]) != u32_at(bytes, 12) {
        return Err("WAL file header checksum mismatch".into());
    }
    Ok(())
}

pub(super) fn check_group_header(bytes: &[u8; GROUP_HEADER_BYTES]) -> Result<Header, String> {
    if &bytes[..4] != GROUP_MAGIC {
        return Err("group header signature mismatch".into());
    }
    if checksum(&bytes[..28]) != u32_at(bytes, 28) {
        return Err("group header checksum mismatch".into());
    }
    let header = Header {
        number: u64_at(bytes, 4),
        first: u64_at(bytes, 12),
        count: u32_at(bytes, 20) as usize,
        payload_len: u32_at(bytes, 24) as usize,
    };
    if !(1..=MAX_GROUP_ITEMS).contains(&header.count) {
        return Err("invalid group entry count".into());
    }
    if header.payload_len < header.count * 14
        || header.payload_len > MAX_GROUP_BYTES - GROUP_OVERHEAD
    {
        return Err("invalid group frame length".into());
    }
    Ok(header)
}

pub(super) fn encode_frame(group: &Group) -> Result<Vec<u8>, String> {
    let payload_len = group.payload_len();
    let frame_len = payload_len + GROUP_OVERHEAD;
    if frame_len > MAX_GROUP_BYTES {
        return Err(format!(
            "group frame is {frame_len} bytes, maximum is {MAX_GROUP_BYTES}"
        ));
    }

    let mut output = Vec::with_capacity(frame_len);
    output.extend_from_slice(GROUP_MAGIC);
    output.extend_from_slice(&group.number().to_le_bytes());
    output.extend_from_slice(&group.first().to_le_bytes());
    output.extend_from_slice(&(group.entries().len() as u32).to_le_bytes());
    output.extend_from_slice(&(payload_len as u32).to_le_bytes());
    output.extend_from_slice(&checksum(&output).to_le_bytes());

    for entry in group.entries() {
        let proposal = &entry.proposal;
        let ticket = proposal.ticket().as_str().as_bytes();
        output.push(ticket.len() as u8);
        output.push(proposal.tier().wire());
        output.extend_from_slice(&(proposal.operations().len() as u16).to_le_bytes());
        output.push(0);
        output.extend_from_slice(ticket);
        for operation in proposal.operations() {
            let key = operation.key();
            let value = operation.value();
            output.push(u8::from(value.is_some()));
            output.extend_from_slice(&(key.len() as u16).to_le_bytes());
            output.extend_from_slice(&(value.map_or(0, <[u8]>::len) as u32).to_le_bytes());
            output.extend_from_slice(key);
            if let Some(value) = value {
                output.extend_from_slice(value);
            }
        }
    }

    let payload_checksum = checksum(&output[GROUP_HEADER_BYTES..]);
    output.extend_from_slice(TRAILER_MAGIC);
    output.extend_from_slice(&payload_checksum.to_le_bytes());
    output.extend_from_slice(&group.number().to_le_bytes());
    output.extend_from_slice(&(frame_len as u32).to_le_bytes());
    let trailer_crc = checksum(&output[GROUP_HEADER_BYTES + payload_len..]);
    output.extend_from_slice(&trailer_crc.to_le_bytes());
    debug_assert_eq!(output.len(), frame_len);
    Ok(output)
}

pub(super) fn decode(
    header: Header,
    payload: &[u8],
    trailer: &[u8; GROUP_TRAILER_BYTES],
) -> Result<Group, String> {
    if &trailer[..4] != TRAILER_MAGIC || checksum(&trailer[..20]) != u32_at(trailer, 20) {
        return Err("invalid group trailer signature or checksum".into());
    }
    if u64_at(trailer, 8) != header.number || u32_at(trailer, 16) as usize != header.frame_len() {
        return Err("group trailer does not match its header".into());
    }
    if checksum(payload) != u32_at(trailer, 4) {
        return Err("group payload checksum mismatch".into());
    }

    let mut input = Slice::new(payload);
    let mut entries = Vec::with_capacity(header.count);
    for position in 0..header.count {
        let proposal = decode_proposal(&mut input)
            .map_err(|message| format!("transaction {}: {message}", position + 1))?;
        entries.push(Arc::new(proposal));
    }
    if !input.unread.is_empty() {
        return Err("trailing bytes in a complete group payload".into());
    }
    Group::new(header.number, header.first, entries)
}

fn decode_proposal(input: &mut Slice<'_>) -> Result<Proposal, String> {
    let ticket_len = usize::from(input.byte()?);
    let tier = Tier::from_wire(input.byte()?)?;
    let operation_count = usize::from(input.short()?);
    if input.byte()? != 0 || !(1..=MAX_OPERATIONS).contains(&operation_count) {
        return Err("invalid reserved field or operation count".into());
    }
    if !(1..=MAX_TICKET_BYTES).contains(&ticket_len) {
        return Err("invalid ticket length".into());
    }
    let ticket =
        std::str::from_utf8(input.take(ticket_len)?).map_err(|_| "ticket is not valid UTF-8")?;
    let ticket = Ticket::new(ticket)?;
    let mut operations = Vec::with_capacity(operation_count);
    for _ in 0..operation_count {
        let opcode = input.byte()?;
        let key_len = usize::from(input.short()?);
        let value_len = input.int()? as usize;
        if !(1..=MAX_KEY_BYTES).contains(&key_len) || value_len > MAX_VALUE_BYTES {
            return Err("key or value length exceeds format bounds".into());
        }
        let key = input.take(key_len)?.to_vec();
        let operation = match opcode {
            0 if value_len == 0 => Operation::Delete { key },
            1 => Operation::Put {
                key,
                value: input.take(value_len)?.to_vec(),
            },
            _ => return Err("invalid operation code or delete value length".into()),
        };
        operations.push(operation);
    }
    Proposal::new(ticket, tier, operations)
}

struct Slice<'a> {
    unread: &'a [u8],
}

impl<'a> Slice<'a> {
    fn new(unread: &'a [u8]) -> Self {
        Self { unread }
    }

    fn take(&mut self, length: usize) -> Result<&'a [u8], String> {
        let (head, tail) = self
            .unread
            .split_at_checked(length)
            .ok_or("transaction fields exceed group body")?;
        self.unread = tail;
        Ok(head)
    }

    fn byte(&mut self) -> Result<u8, String> {
        Ok(self.take(1)?[0])
    }

    fn short(&mut self) -> Result<u16, String> {
        let bytes: [u8; 2] = self.take(2)?.try_into().expect("fixed two-byte field");
        Ok(u16::from_le_bytes(bytes))
    }

    fn int(&mut self) -> Result<u32, String> {
        Ok(u32_at(self.take(4)?, 0))
    }
}

fn u32_at(bytes: &[u8], offset: usize) -> u32 {
    let word = bytes[offset..offset + 4]
        .try_into()
        .expect("fixed u32 field");
    u32::from_le_bytes(word)
}

fn u64_at(bytes: &[u8], offset: usize) -> u64 {
    let word = bytes[offset..offset + 8]
        .try_into()
        .expect("fixed u64 field");
    u64::from_le_bytes(word)
}

const CHECKSUM_TABLE: [u32; 256] = crc_table();

const fn crc_table() -> [u32; 256] {
    let mut table = [0; 256];
    let mut index = 0;
    while index < table.len() {
        let mut word = index as u32;
        let mut bit = 0;
        while bit < 8 {
            word = (word >> 1) ^ (0xedb8_8320 & 0u32.wrapping_sub(word & 1));
            bit += 1;
        }
        table[index] = word;
        index += 1;
    }
    table
}

fn checksum(data: &[u8]) -> u32 {
    let mut crc = u32::MAX;
    for &byte in data {
        let index = ((crc ^ u32::from(byte)) & 0xff) as usize;
        crc = (crc >> 8) ^ CHECKSUM_TABLE[index];
    }
    !crc
}
