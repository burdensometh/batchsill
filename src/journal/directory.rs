use std::fs::{self, File, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::Path;

use crate::model::Group;

use super::archive::GroupArchive;
use super::format::file_header;
use super::reader::{scan, GroupLocation, Recovery};
use super::writer::Journal;

pub(super) const LOCK_FILE: &str = "writer.lock";
pub(super) const WAL_FILE: &str = "ledger.wal";

pub fn open(
    root: &Path,
    replay: impl FnMut(&Group, GroupLocation) -> Result<(), String>,
) -> Result<(Journal, GroupArchive, Recovery), String> {
    ensure_directory(root).map_err(|error| format!("create store {}: {error}", root.display()))?;
    let directory = File::open(root).map_err(|error| format!("open store directory: {error}"))?;
    let lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(root.join(LOCK_FILE))
        .map_err(|error| format!("open writer lock: {error}"))?;
    lock.try_lock()
        .map_err(|error| format!("store already open or cannot be locked: {error}"))?;

    let mut file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(root.join(WAL_FILE))
        .map_err(|error| format!("open ledger: {error}"))?;
    if file
        .metadata()
        .map_err(|error| format!("stat ledger: {error}"))?
        .len()
        == 0
    {
        file.write_all(&file_header())
            .map_err(|error| format!("write WAL file header: {error}"))?;
        file.sync_all()
            .map_err(|error| format!("sync WAL file header: {error}"))?;
    }
    directory
        .sync_all()
        .map_err(|error| format!("sync store directory: {error}"))?;

    let mut locations = Vec::new();
    let mut replay = replay;
    let recovery = scan(&mut file, |group, location| {
        locations.push(location);
        replay(group, location)
    })?;
    if recovery.tail.discarded_bytes() != 0 {
        file.set_len(recovery.end)
            .map_err(|error| format!("truncate incomplete group: {error}"))?;
    }
    file.sync_all()
        .map_err(|error| format!("sync recovered WAL: {error}"))?;
    file.seek(SeekFrom::Start(recovery.end))
        .map_err(|error| format!("seek to append point: {error}"))?;
    let reader = OpenOptions::new()
        .read(true)
        .open(root.join(WAL_FILE))
        .map_err(|error| format!("open ledger archive handle: {error}"))?;
    let archive = GroupArchive::new(reader, &locations);
    Ok((Journal::new(file, lock, recovery), archive, recovery))
}

fn ensure_directory(path: &Path) -> std::io::Result<()> {
    match fs::create_dir(path) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists && path.is_dir() => {
            return Ok(());
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            if let Some(parent) = path.parent().filter(|path| !path.as_os_str().is_empty()) {
                ensure_directory(parent)?;
                match fs::create_dir(path) {
                    Ok(()) => {}
                    Err(error)
                        if error.kind() == std::io::ErrorKind::AlreadyExists && path.is_dir() => {}
                    Err(error) => return Err(error),
                }
            } else {
                return Err(error);
            }
        }
        Err(error) => return Err(error),
    }
    let parent = path
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    File::open(parent)?.sync_all()
}

pub fn inspect(
    root: &Path,
    visit: impl FnMut(&Group, GroupLocation) -> Result<(), String>,
) -> Result<Recovery, String> {
    let lock = File::open(root.join(LOCK_FILE))
        .map_err(|error| format!("open inspection lock: {error}"))?;
    lock.try_lock_shared()
        .map_err(|error| format!("store is active or cannot be locked for inspection: {error}"))?;
    let mut file = File::open(root.join(WAL_FILE))
        .map_err(|error| format!("open WAL for inspection: {error}"))?;
    scan(&mut file, visit)
}
