use std::fs::File;
use std::io::Write;
use std::time::{Duration, Instant};

use crate::model::Group;

use super::format::encode_frame;
use super::reader::{GroupLocation, Recovery};

pub struct Journal {
    file: File,
    _lock: File,
    groups: u64,
    watermark: u64,
    end: u64,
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
        }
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

        let frame = encode_frame(group)?;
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
