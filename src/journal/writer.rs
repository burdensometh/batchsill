use std::fs::File;
use std::io::{Seek, SeekFrom, Write};
use std::time::{Duration, Instant};

use crate::model::Group;

use super::format::encode;
use super::reader::{scan, GroupLocation, Recovery};

pub struct Journal {
    file: File,
    _lock: File,
    groups: u64,
    watermark: u64,
    end: u64,
    /// Synthetic `sync_all` failure armed by the fault controller. The frame
    /// bytes are already written when this is consumed, exactly like a real
    /// fsync error.
    sync_failure: Option<String>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum JournalEvent {
    BeforeWrite {
        location: GroupLocation,
    },
    PrefixWritten {
        offset: u64,
    },
    BeforeSync {
        location: GroupLocation,
    },
    Synced {
        location: GroupLocation,
        elapsed: Duration,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Append {
    pub location: GroupLocation,
    pub bytes: usize,
    pub sync_elapsed: Duration,
}

impl Journal {
    pub(super) fn new(file: File, lock: File, recovery: Recovery) -> Self {
        Self {
            file,
            _lock: lock,
            groups: recovery.groups,
            watermark: recovery.watermark,
            end: recovery.end,
            sync_failure: None,
        }
    }

    /// Arm a one-shot failure for the next frame synchronization.
    pub fn fail_next_sync(&mut self, message: impl Into<String>) {
        self.sync_failure = Some(message.into());
    }

    /// Re-scan the same open WAL after a failed append. Any complete frame that
    /// reached storage is replayed into the catalog, an incomplete trailing
    /// frame is truncated and synced away, and the descriptor re-seeks to the
    /// retained end. The process keeps the same file and writer lock.
    pub fn reopen(
        mut self,
        mut replay: impl FnMut(&Group, GroupLocation) -> Result<(), String>,
    ) -> Result<(Self, Recovery), String> {
        let recovery = scan(&mut self.file, &mut replay)?;
        if recovery.tail.discarded_bytes() != 0 {
            self.file
                .set_len(recovery.end)
                .map_err(|error| format!("truncate incomplete group: {error}"))?;
        }
        self.file
            .sync_all()
            .map_err(|error| format!("sync recovered WAL: {error}"))?;
        self.file
            .seek(SeekFrom::Start(recovery.end))
            .map_err(|error| format!("seek to append point: {error}"))?;
        Ok((
            Self {
                file: self.file,
                _lock: self._lock,
                groups: recovery.groups,
                watermark: recovery.watermark,
                end: recovery.end,
                sync_failure: None,
            },
            recovery,
        ))
    }

    pub fn append(
        &mut self,
        group: &Group,
        cut: Option<usize>,
        mut notify: impl FnMut(JournalEvent),
    ) -> Result<Append, String> {
        if self.groups.checked_add(1) != Some(group.number())
            || self.watermark.checked_add(1) != Some(group.first())
        {
            return Err("append would introduce a gap in the journal".into());
        }

        let frame = encode(group)?;
        let end = self
            .end
            .checked_add(frame.len() as u64)
            .ok_or("WAL offset space exhausted")?;
        let location = GroupLocation {
            start: self.end,
            end,
        };
        notify(JournalEvent::BeforeWrite { location });
        if let Some(cut) = cut {
            let prefix_len = cut.clamp(1, frame.len() - 1);
            self.write(&frame[..prefix_len], location.start)?;
            notify(JournalEvent::PrefixWritten {
                offset: location.start + prefix_len as u64,
            });
            self.write(&frame[prefix_len..], location.start + prefix_len as u64)?;
        } else {
            self.write(&frame, location.start)?;
        }
        notify(JournalEvent::BeforeSync { location });
        if let Some(failure) = self.sync_failure.take() {
            return Err(format!("sync WAL at byte {end}: {failure}"));
        }

        let start = Instant::now();
        self.file
            .sync_all()
            .map_err(|error| format!("sync WAL at byte {end}: {error}"))?;
        let elapsed = start.elapsed();
        self.end = end;
        self.groups = group.number();
        self.watermark = group.watermark();
        notify(JournalEvent::Synced { location, elapsed });
        Ok(Append {
            location,
            bytes: frame.len(),
            sync_elapsed: elapsed,
        })
    }

    fn write(&mut self, data: &[u8], offset: u64) -> Result<(), String> {
        self.file
            .write_all(data)
            .map_err(|error| format!("write WAL at byte {offset}: {error}"))
    }
}
