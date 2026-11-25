use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, BufWriter, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use crate::gateway::{read_line, MAX_RESPONSE_LINE_BYTES};
use crate::model::{hex, unhex, MAX_KEY_BYTES, MAX_VALUE_BYTES};

use super::transport::Peer;

pub(super) struct Capture {
    address: SocketAddr,
    output: PathBuf,
    pub lower: Option<Vec<u8>>,
    pub upper: Option<Vec<u8>>,
    pub batch: usize,
}

impl Capture {
    pub fn new(address: SocketAddr, output: PathBuf) -> Self {
        Self {
            address,
            output,
            lower: None,
            upper: None,
            batch: 16,
        }
    }
}

pub(super) fn capture(config: &Capture, output: &mut impl Write) -> Result<(), String> {
    crate::catalog::Range::new(
        config.lower.clone(),
        config.upper.clone(),
        None,
        config.batch,
    )?;
    let mut peer = Peer::new(config.address, Duration::from_secs(12))?;
    let pin = peer.request("PIN")?;
    pin.require_success()?;
    let header = pin.header().split('\t').collect::<Vec<_>>();
    let ["PINNED", water, group] = header.as_slice() else {
        return Err("expected snapshot pin from service".into());
    };
    let id = Identity::parse(water, group)?;
    let mut target = OutputFile::create(&config.output)?;
    writeln!(
        target.file,
        "BATCHSILL_SNAPSHOT\t1\t{}\t{}",
        id.watermark, id.group
    )
    .map_err(write_problem)?;
    let lower = config.lower.as_deref().map_or_else(|| "-".into(), hex);
    let upper = config.upper.as_deref().map_or_else(|| "-".into(), hex);
    writeln!(target.file, "RANGE\t{lower}\t{upper}").map_err(write_problem)?;
    let mut after = "-".to_string();
    let mut count = 0u64;
    let mut last_key = None;
    loop {
        let response = peer.request(&format!(
            "PAGE\tpinned\t{lower}\t{upper}\t{after}\t{}",
            config.batch
        ))?;
        response.require_success()?;
        let fields = response.header().split('\t').collect::<Vec<_>>();
        let ["PAGE", water, announced, next] = fields.as_slice() else {
            return Err("expected a pinned page from service".into());
        };
        if number::<u64>(water, "page watermark")? != id.watermark {
            return Err("server changed the snapshot watermark during export".into());
        }
        let accepted: usize = number(announced, "page entry count")?;
        if accepted > config.batch || response.rows.len() != accepted + 2 {
            return Err("page row count disagrees with its header".into());
        }
        for row in response.rows.iter().skip(1).take(accepted) {
            let entry = Row::parse(row, id.watermark)?;
            check_key(
                &entry,
                &mut last_key,
                config.lower.as_deref(),
                config.upper.as_deref(),
            )?;
            writeln!(target.file, "{row}").map_err(write_problem)?;
            count += 1;
        }
        if *next == "-" {
            break;
        }
        if accepted == 0 || last_key.as_deref().map(hex).as_deref() != Some(*next) {
            return Err("page continuation does not identify the final row".into());
        }
        after = (*next).to_owned();
    }
    let release = peer.request("UNPIN")?;
    if release.tag() != "UNPINNED" {
        return Err("server refused to release the snapshot view".into());
    }
    writeln!(target.file, "END\t{count}").map_err(write_problem)?;
    target.commit()?;
    writeln!(output, "EXPORTED\t{count}\t{}\t{}", id.watermark, id.group).map_err(write_problem)?;
    output.flush().map_err(write_problem)
}

struct OutputFile {
    pending: PathBuf,
    target: PathBuf,
    file: BufWriter<File>,
}

impl OutputFile {
    fn create(target: &Path) -> Result<Self, String> {
        if target.exists() {
            return Err(format!("output already exists: {}", target.display()));
        }
        let name = target
            .file_name()
            .ok_or("snapshot output must name a file")?;
        let mut temp = name.to_owned();
        temp.push(format!(".batchsill-{}.pending", std::process::id()));
        let pending = target.with_file_name(temp);
        let file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&pending)
            .map_err(|error| format!("create {}: {error}", pending.display()))?;
        Ok(Self {
            pending,
            target: target.to_path_buf(),
            file: BufWriter::new(file),
        })
    }

    fn commit(mut self) -> Result<(), String> {
        self.file.flush().map_err(write_problem)?;
        self.file.get_ref().sync_all().map_err(write_problem)?;
        fs::hard_link(&self.pending, &self.target)
            .map_err(|error| format!("install {}: {error}", self.target.display()))?;
        fs::remove_file(&self.pending).map_err(write_problem)?;
        let parent = self
            .target
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        File::open(parent)
            .and_then(|directory| directory.sync_all())
            .map_err(write_problem)
    }
}

impl Drop for OutputFile {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.pending);
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
struct Identity {
    watermark: u64,
    group: u64,
}

impl Identity {
    fn parse(water: &str, group: &str) -> Result<Self, String> {
        let report = Self {
            watermark: number(water, "snapshot watermark")?,
            group: number(group, "snapshot group")?,
        };
        if report.group > report.watermark || (report.group == 0) != (report.watermark == 0) {
            return Err("impossible snapshot version coordinates".into());
        }
        Ok(report)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct Row {
    key: Vec<u8>,
    sequence: u64,
    value: Vec<u8>,
}

impl Row {
    fn parse(line: &str, watermark: u64) -> Result<Self, String> {
        let fields = line.split('\t').collect::<Vec<_>>();
        let ["ENTRY", key, seq, value] = fields.as_slice() else {
            return Err("invalid snapshot entry".into());
        };
        let sequence = number(seq, "entry sequence")?;
        if sequence == 0 || sequence > watermark {
            return Err("snapshot contains a row outside its watermark".into());
        }
        let key = super::inspect::parse_key(key)?;
        let value = unhex(value, MAX_VALUE_BYTES)?;
        Ok(Self {
            key,
            sequence,
            value,
        })
    }
}

fn check_key(
    row: &Row,
    last: &mut Option<Vec<u8>>,
    lower: Option<&[u8]>,
    upper: Option<&[u8]>,
) -> Result<(), String> {
    if lower.is_some_and(|lower| row.key.as_slice() < lower)
        || upper.is_some_and(|upper| row.key.as_slice() >= upper)
        || last.as_ref().is_some_and(|last| last >= &row.key)
    {
        return Err(format!(
            "snapshot key {} is out of bounds or out of order",
            hex(&row.key)
        ));
    }
    *last = Some(row.key.clone());
    Ok(())
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct Bounds {
    lower: Option<Vec<u8>>,
    upper: Option<Vec<u8>>,
}

impl Bounds {
    fn parse(line: &str) -> Result<Self, String> {
        let fields = line.split('\t').collect::<Vec<_>>();
        let ["RANGE", lower, upper] = fields.as_slice() else {
            return Err("expected bounds after snapshot header".into());
        };
        let value = Self {
            lower: decode_optional(lower)?,
            upper: decode_optional(upper)?,
        };
        if let (Some(lower), Some(upper)) = (&value.lower, &value.upper) {
            if lower >= upper {
                return Err("snapshot key range is reversed or empty".into());
            }
        }
        Ok(value)
    }
}

fn decode_optional(raw: &str) -> Result<Option<Vec<u8>>, String> {
    match raw {
        "-" => Ok(None),
        _ => {
            let key = unhex(raw, MAX_KEY_BYTES)?;
            if key.is_empty() {
                return Err("snapshot bounds cannot use empty keys".into());
            }
            Ok(Some(key))
        }
    }
}

struct SnapshotInput {
    file: BufReader<File>,
    identity: Identity,
    bounds: Bounds,
    buffer: Vec<u8>,
    last_key: Option<Vec<u8>>,
    rows: u64,
    eof: bool,
}

impl SnapshotInput {
    fn open(path: &Path) -> Result<Self, String> {
        let file = File::open(path).map_err(|error| format!("open {}: {error}", path.display()))?;
        let mut file = BufReader::new(file);
        let mut buffer = Vec::new();
        let header = input_row(&mut file, &mut buffer)?;
        let fields = header.split('\t').collect::<Vec<_>>();
        let ["BATCHSILL_SNAPSHOT", "1", water, group] = fields.as_slice() else {
            return Err("invalid snapshot header or version".into());
        };
        let identity = Identity::parse(water, group)?;
        let bounds = Bounds::parse(input_row(&mut file, &mut buffer)?)?;
        Ok(Self {
            file,
            identity,
            bounds,
            buffer,
            last_key: None,
            rows: 0,
            eof: false,
        })
    }

    fn read(&mut self) -> Result<Option<Row>, String> {
        if self.eof {
            return Ok(None);
        }
        let row = input_row(&mut self.file, &mut self.buffer)?;
        if let Some(count) = row.strip_prefix("END\t") {
            if number::<u64>(count, "snapshot row count")? != self.rows {
                return Err("snapshot trailer row count disagrees".into());
            }
            if read_line(&mut self.file, &mut self.buffer, MAX_RESPONSE_LINE_BYTES)
                .map_err(read_problem)?
            {
                return Err("snapshot contains bytes after its trailer".into());
            }
            self.eof = true;
            return Ok(None);
        }
        let row = Row::parse(row, self.identity.watermark)?;
        check_key(
            &row,
            &mut self.last_key,
            self.bounds.lower.as_deref(),
            self.bounds.upper.as_deref(),
        )?;
        self.rows += 1;
        Ok(Some(row))
    }
}

pub(super) fn compare(
    left: &Path,
    right: &Path,
    limit: usize,
    output: &mut impl Write,
) -> Result<(), String> {
    let mut left = SnapshotInput::open(left)?;
    let mut right = SnapshotInput::open(right)?;
    if left.bounds != right.bounds {
        return Err("snapshots use different key ranges".into());
    }
    let mut a = left.read()?;
    let mut b = right.read()?;
    let mut differences = Differences::new(limit, output);
    loop {
        match (&a, &b) {
            (Some(old), Some(new)) if old.key == new.key => {
                if old != new {
                    differences.add("CHANGED", &old.key, Some(old.sequence), Some(new.sequence))?;
                }
                a = left.read()?;
                b = right.read()?;
            }
            (Some(old), Some(new)) if old.key < new.key => {
                differences.add("LEFT_ONLY", &old.key, Some(old.sequence), None)?;
                a = left.read()?;
            }
            (Some(_), Some(new)) | (None, Some(new)) => {
                differences.add("RIGHT_ONLY", &new.key, None, Some(new.sequence))?;
                b = right.read()?;
            }
            (Some(old), None) => {
                differences.add("LEFT_ONLY", &old.key, Some(old.sequence), None)?;
                a = left.read()?;
            }
            (None, None) => break,
        }
    }
    differences.finish(left.identity, right.identity)
}

struct Differences<'a, W> {
    limit: usize,
    count: usize,
    writer: &'a mut W,
}

impl<'a, W: Write> Differences<'a, W> {
    fn new(limit: usize, writer: &'a mut W) -> Self {
        Self {
            limit,
            count: 0,
            writer,
        }
    }

    fn add(
        &mut self,
        kind: &str,
        key: &[u8],
        old: Option<u64>,
        new: Option<u64>,
    ) -> Result<(), String> {
        if self.count < self.limit {
            writeln!(
                self.writer,
                "{kind}\t{}\t{}\t{}",
                hex(key),
                decimal_or_dash(old),
                decimal_or_dash(new),
            )
            .map_err(write_problem)?;
        }
        self.count += 1;
        Ok(())
    }

    fn finish(self, left: Identity, right: Identity) -> Result<(), String> {
        writeln!(
            self.writer,
            "SNAPSHOT_DIFF\tleft_group={}\tleft_watermark={}\tright_group={}\tright_watermark={}\tchanges={}\tshown={}",
            left.group, left.watermark, right.group, right.watermark, self.count, self.count.min(self.limit),
        ).map_err(write_problem)?;
        self.writer.flush().map_err(write_problem)
    }
}

fn decimal_or_dash(value: Option<u64>) -> String {
    value.map_or_else(|| "-".into(), |value| value.to_string())
}

fn input_row<'a>(input: &mut BufReader<File>, buffer: &'a mut Vec<u8>) -> Result<&'a str, String> {
    if !read_line(input, buffer, MAX_RESPONSE_LINE_BYTES).map_err(read_problem)? {
        return Err("snapshot ended before its trailer".into());
    }
    std::str::from_utf8(buffer).map_err(|error| format!("snapshot row was not UTF-8: {error}"))
}

fn number<T: std::str::FromStr>(field: &str, label: &str) -> Result<T, String> {
    field.parse().map_err(|_| format!("invalid {label}"))
}

fn read_problem(error: io::Error) -> String {
    format!("read snapshot: {error}")
}

fn write_problem(error: io::Error) -> String {
    format!("write snapshot: {error}")
}
