use std::fs::File;
use std::io::{Seek, SeekFrom};

use crate::model::Group;

use super::reader::{read_frame_at, GroupLocation};

/// Read-only view over the journal indexed by group number.
///
/// A group enters the index only after it has been published, so a frame that
/// reached storage but was never made visible to readers is never reachable
/// here. The archive owns an independent file handle and never disturbs the
/// writer's append position.
pub struct GroupArchive {
    file: File,
    index: Vec<GroupLocation>,
}

impl GroupArchive {
    pub(super) fn new(mut file: File, recovered: &[GroupLocation]) -> Self {
        let _ = file.seek(SeekFrom::Start(0));
        Self {
            file,
            index: recovered.to_vec(),
        }
    }

    /// Records a newly published group. Only the commit worker calls this, and
    /// strictly after catalog publication.
    pub fn note(&mut self, group: u64, location: GroupLocation) -> Result<(), String> {
        if group != self.index.len() as u64 + 1 {
            return Err(format!(
                "archive cannot index group {group} after group {}",
                self.index.len()
            ));
        }
        self.index.push(location);
        Ok(())
    }

    pub fn published(&self) -> u64 {
        self.index.len() as u64
    }

    /// Reads one published group by its 1-based number, returning the decoded
    /// group together with its physical frame location. A cloned file handle
    /// keeps this call behind a shared lock without disturbing other readers.
    pub fn read(&self, group: u64) -> Result<(Group, GroupLocation), String> {
        let location = *self
            .index
            .get(
                group
                    .checked_sub(1)
                    .ok_or("group numbers start at 1")?
                    as usize,
            )
            .ok_or_else(|| format!("group {group} is not published"))?;
        let mut reader = self
            .file
            .try_clone()
            .map_err(|error| format!("clone archive handle: {error}"))?;
        read_frame_at(&mut reader, location.start)
    }
}
