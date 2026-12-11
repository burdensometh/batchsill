use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use crate::journal::{GroupArchive, GroupLocation};
use crate::model::{Group, Ticket};

const DIRECTORY: &str = "subscriptions";

/// One group handed to a downstream pull, with its physical frame location.
pub struct Pulled {
    pub group: Group,
    pub location: GroupLocation,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SubscriptionInfo {
    pub name: Ticket,
    pub cursor: u64,
    pub lag: u64,
}

/// Persistent per-subscription group cursors.
///
/// A cursor is the number of the last group the downstream has fully processed
/// and acknowledged. Cursors are stored as one small, atomically replaced file
/// per subscription so that a process restart resumes every downstream at the
/// exact group following its last durable acknowledgement.
pub struct Registry {
    directory: PathBuf,
    state: Mutex<BTreeMap<Ticket, u64>>,
}

impl Registry {
    /// Loads every cursor already present under `root/subscriptions`.
    pub fn open(root: &Path) -> Result<Self, String> {
        let directory = root.join(DIRECTORY);
        fs::create_dir_all(&directory)
            .map_err(|error| format!("create subscriptions directory: {error}"))?;
        let mut state = BTreeMap::new();
        for entry in fs::read_dir(&directory)
            .map_err(|error| format!("read subscriptions directory: {error}"))?
        {
            let entry = entry.map_err(|error| format!("scan subscription cursor: {error}"))?;
            let path = entry.path();
            if !path.is_file() || path.extension().is_some() {
                continue;
            }
            let Some(label) = path.file_name().and_then(|name| name.to_str()) else {
                continue;
            };
            let name = Ticket::new(label)?;
            let raw = fs::read_to_string(&path)
                .map_err(|error| format!("read cursor for {label}: {error}"))?;
            let cursor = raw
                .trim()
                .parse()
                .map_err(|_| format!("cursor for {label} is not a decimal group number"))?;
            state.insert(name, cursor);
        }
        Ok(Self {
            directory,
            state: Mutex::new(state),
        })
    }

    /// Registers a subscription, creating a cursor at group 0 when unknown and
    /// returning the stored cursor otherwise.
    pub fn subscribe(&self, name: &Ticket) -> Result<u64, String> {
        let mut state = self.state.lock().expect("subscription lock");
        if let Some(cursor) = state.get(name) {
            return Ok(*cursor);
        }
        let path = self.path(name);
        OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&path)
            .and_then(|mut file| {
                writeln!(file, "0")?;
                file.sync_all()
            })
            .map_err(|error| format!("create cursor for {}: {error}", name.as_str()))?;
        sync_directory(&self.directory)?;
        state.insert(name.clone(), 0);
        Ok(0)
    }

    /// Returns the stored cursor for a registered subscription, failing for an
    /// unknown name.
    pub fn cursor_of(&self, name: &Ticket) -> Result<u64, String> {
        self.cursor(name)
    }

    /// Advances a subscription cursor to a delivered, published group and
    /// durably records it before returning.
    pub fn ack(
        &self,
        archive: &GroupArchive,
        name: &Ticket,
        group: u64,
    ) -> Result<u64, String> {
        let mut state = self.state.lock().expect("subscription lock");
        let cursor = state
            .get(name)
            .ok_or_else(|| format!("unknown subscription {}", name.as_str()))?;
        if group <= *cursor {
            return Err(format!(
                "acknowledgement {group} does not follow cursor {cursor}"
            ));
        }
        if group > archive.published() {
            return Err(format!("group {group} is not published"));
        }
        let path = self.path(name);
        let temporary = path.with_extension("tmp");
        {
            let mut file = OpenOptions::new()
                .create(true)
                .truncate(true)
                .write(true)
                .open(&temporary)
                .map_err(|error| format!("stage cursor for {}: {error}", name.as_str()))?;
            writeln!(file, "{group}")
                .map_err(|error| format!("write cursor for {}: {error}", name.as_str()))?;
            file.sync_all()
                .map_err(|error| format!("sync cursor for {}: {error}", name.as_str()))?;
        }
        fs::rename(&temporary, &path)
            .map_err(|error| format!("publish cursor for {}: {error}", name.as_str()))?;
        sync_directory(&self.directory)?;
        state.insert(name.clone(), group);
        Ok(group)
    }

    /// Describes every subscription with its lag behind the published head.
    pub fn snapshot(&self, published: u64) -> Vec<SubscriptionInfo> {
        let state = self.state.lock().expect("subscription lock");
        state
            .iter()
            .map(|(name, cursor)| SubscriptionInfo {
                name: name.clone(),
                cursor: *cursor,
                lag: published.saturating_sub(*cursor),
            })
            .collect()
    }

    fn cursor(&self, name: &Ticket) -> Result<u64, String> {
        self.state
            .lock()
            .expect("subscription lock")
            .get(name)
            .copied()
            .ok_or_else(|| format!("unknown subscription {}", name.as_str()))
    }

    fn path(&self, name: &Ticket) -> PathBuf {
        self.directory.join(name.as_str())
    }
}

fn sync_directory(directory: &Path) -> Result<(), String> {
    File::open(directory)
        .and_then(|dir| dir.sync_all())
        .map_err(|error| format!("sync subscriptions directory: {error}"))
}
