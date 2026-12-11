use std::io::Write;
use std::net::SocketAddr;
use std::thread;
use std::time::{Duration, Instant};

use super::transport::Peer;

pub(super) struct CutoffConfig {
    pub address: SocketAddr,
    pub timeout_ms: u64,
    pub poll_ms: u64,
}

impl CutoffConfig {
    pub fn new(address: SocketAddr) -> Self {
        Self {
            address,
            timeout_ms: 60_000,
            poll_ms: 25,
        }
    }

    fn validate(&self) -> Result<(), String> {
        if !(1..=300_000).contains(&self.timeout_ms) {
            return Err("cutoff timeout must be 1–300000 ms".into());
        }
        if !(1..=10_000).contains(&self.poll_ms) || self.poll_ms > self.timeout_ms {
            return Err("cutoff poll interval must be 1–10000 ms and fit the timeout".into());
        }
        Ok(())
    }
}

/// Parsed `CUTOFF id state watermark group covered detail` row.
struct CutoffRow {
    id: u64,
    state: String,
    detail: String,
}

fn parse_row(line: &str) -> Result<CutoffRow, String> {
    let fields: Vec<&str> = line.split('\t').collect();
    match fields.as_slice() {
        ["CUTOFF", id, state, _watermark, _group, _covered, detail] => Ok(CutoffRow {
            id: id.parse().map_err(|_| format!("invalid cutoff id in {line}"))?,
            state: (*state).to_owned(),
            detail: (*detail).to_owned(),
        }),
        _ => Err(format!("unexpected cutoff response: {line}")),
    }
}

/// Take a cutoff, poll until it is completed or failed, and print the terminal
/// row. This is the command a backup script runs immediately before copying the
/// store directory: success means every transaction accepted at the boundary is
/// synced and visible.
pub(super) fn run(config: &CutoffConfig, output: &mut impl Write) -> Result<(), String> {
    config.validate()?;
    let mut peer = Peer::new(
        config.address,
        Duration::from_millis(config.timeout_ms.min(90_000)),
    )?;
    let begin = peer.request("CUTOFF_BEGIN")?;
    begin.require_success()?;
    let mut current = parse_row(begin.header())?;
    begin.print(output).map_err(|error| error.to_string())?;

    let deadline = Instant::now() + Duration::from_millis(config.timeout_ms);
    loop {
        match current.state.as_str() {
            "completed" => {
                let answer = peer.request(&format!("CUTOFF\t{}", current.id))?;
                answer.require_success()?;
                answer.print(output).map_err(|error| error.to_string())?;
                return Ok(());
            }
            "failed" => {
                let answer = peer.request(&format!("CUTOFF\t{}", current.id))?;
                let _ = answer.print(output);
                return Err(format!(
                    "cutoff {} reached sync-failed state: {}",
                    current.id, current.detail
                ));
            }
            _ => {}
        }

        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(format!(
                "cutoff {} remained waiting after {} ms",
                current.id, config.timeout_ms
            ));
        }
        thread::sleep(remaining.min(Duration::from_millis(config.poll_ms)));
        let answer = peer.request(&format!("CUTOFF\t{}", current.id))?;
        answer.require_success()?;
        current = parse_row(answer.header())?;
    }
}

/// Print the recent cutoff history (`CUTOFFS` reply).
pub(super) fn list(address: SocketAddr, limit: usize, output: &mut impl Write) -> Result<(), String> {
    if !(1..=128).contains(&limit) {
        return Err("cutoff list limit must be 1–128".into());
    }
    let mut peer = Peer::new(address, Duration::from_secs(5))?;
    let answer = peer.request(&format!("CUTOFFS\t{limit}"))?;
    answer.require_success()?;
    answer.print(output).map_err(|error| error.to_string())
}
