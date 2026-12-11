use std::fs::File;
use std::io::{Read, Seek, SeekFrom};

use crate::model::Group;

use super::format::{
    check_file_header, check_group_header, decode, FILE_HEADER_BYTES, GROUP_HEADER_BYTES,
    GROUP_TRAILER_BYTES,
};

/// Reads and validates one complete group frame starting at `start`.
pub(super) fn read_frame_at(
    file: &mut File,
    start: u64,
) -> Result<(Group, GroupLocation), String> {
    file.seek(SeekFrom::Start(start))
        .map_err(|error| format!("seek WAL at byte {start}: {error}"))?;
    let mut raw_header = [0; GROUP_HEADER_BYTES];
    read_at(file, &mut raw_header, start)?;
    let header = check_group_header(&raw_header).map_err(|error| at(start, error))?;

    let mut payload = vec![0; header.payload_len];
    let payload_offset = start + GROUP_HEADER_BYTES as u64;
    read_at(file, &mut payload, payload_offset)?;
    let mut trailer = [0; GROUP_TRAILER_BYTES];
    read_at(
        file,
        &mut trailer,
        payload_offset + header.payload_len as u64,
    )?;

    let group = decode(header, &payload, &trailer).map_err(|error| at(start, error))?;
    let end = start + header.frame_len() as u64;
    Ok((group, GroupLocation { start, end }))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct GroupLocation {
    pub start: u64,
    pub end: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Tail {
    Clean,
    ShortHeader {
        start: u64,
        bytes: u64,
    },
    ShortFrame {
        start: u64,
        bytes: u64,
        expected: u64,
    },
}

impl Tail {
    pub fn discarded_bytes(self) -> u64 {
        match self {
            Self::Clean => 0,
            Self::ShortHeader { bytes, .. } | Self::ShortFrame { bytes, .. } => bytes,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Clean => "clean",
            Self::ShortHeader { .. } => "short_header",
            Self::ShortFrame { .. } => "short_frame",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Recovery {
    pub groups: u64,
    pub watermark: u64,
    pub end: u64,
    pub scanned_len: u64,
    pub tail: Tail,
}

pub(super) fn scan(
    file: &mut File,
    mut visit: impl FnMut(&Group, GroupLocation) -> Result<(), String>,
) -> Result<Recovery, String> {
    let scanned_len = file
        .metadata()
        .map_err(|error| format!("stat WAL: {error}"))?
        .len();
    file.seek(SeekFrom::Start(0))
        .map_err(|error| format!("seek WAL: {error}"))?;

    let mut file_header = [0; FILE_HEADER_BYTES];
    read_at(file, &mut file_header, 0)?;
    check_file_header(&file_header)?;

    let mut recovery = Recovery {
        groups: 0,
        watermark: 0,
        end: FILE_HEADER_BYTES as u64,
        scanned_len,
        tail: Tail::Clean,
    };
    while recovery.end < scanned_len {
        let start = recovery.end;
        let bytes = scanned_len - start;
        if bytes < GROUP_HEADER_BYTES as u64 {
            recovery.tail = Tail::ShortHeader { start, bytes };
            break;
        }

        let mut raw_header = [0; GROUP_HEADER_BYTES];
        read_at(file, &mut raw_header, start)?;
        let header = check_group_header(&raw_header).map_err(|error| at(start, error))?;
        if recovery.groups.checked_add(1) != Some(header.number)
            || recovery.watermark.checked_add(1) != Some(header.first)
        {
            return Err(at(start, "noncontiguous group or transaction sequence"));
        }

        let expected = header.frame_len() as u64;
        if bytes < expected {
            recovery.tail = Tail::ShortFrame {
                start,
                bytes,
                expected,
            };
            break;
        }

        let (group, location) = read_frame_at(file, start).map_err(|error| at(start, error))?;
        let end = location.end;
        visit(&group, location).map_err(|error| at(start, error))?;
        recovery.groups = group.number();
        recovery.watermark = group.watermark();
        recovery.end = end;
    }
    Ok(recovery)
}

fn read_at(file: &mut File, bytes: &mut [u8], offset: u64) -> Result<(), String> {
    file.read_exact(bytes).map_err(|error| at(offset, error))
}

fn at(offset: u64, problem: impl std::fmt::Display) -> String {
    format!("WAL at byte {offset}: {problem}")
}
