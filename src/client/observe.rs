use std::io::Write;
use std::net::SocketAddr;
use std::thread;
use std::time::{Duration, Instant};

use crate::model::{hex, Ticket};

use super::transport::{Peer, Reply};

pub(super) struct WatchConfig {
    address: SocketAddr,
    pub samples: usize,
    pub interval_ms: u64,
    pub after: Option<u64>,
    pub key: Option<Vec<u8>>,
    pub pin: bool,
}

impl WatchConfig {
    pub fn new(address: SocketAddr) -> Self {
        Self {
            address,
            samples: 10,
            interval_ms: 100,
            after: None,
            key: None,
            pin: false,
        }
    }
}

pub(super) fn watch(config: &WatchConfig, output: &mut impl Write) -> Result<(), String> {
    if !(1..=20_000).contains(&config.samples) || !(1..=60_000).contains(&config.interval_ms) {
        return Err("watch needs 1–20000 samples and an interval of 1–60000 ms".into());
    }
    if config.pin && config.key.is_none() {
        return Err("--pin requires --read-key".into());
    }
    let mut peer = Peer::new(config.address, Duration::from_secs(5))?;
    let started = Instant::now();
    let mut after = config.after;
    let mut previous_watermark = 0;
    let mut previous_pid = None;
    let mut pinned = None;
    let key = config.key.as_deref().map(hex);
    if config.pin {
        let response = request_tag(&mut peer, "PIN", "PINNED")?;
        pinned = Some(position(&response, 1)?);
        response.print(output).map_err(|error| error.to_string())?;
    }

    let interval = Duration::from_millis(config.interval_ms);
    let mut next = started;
    for sample in 1..=config.samples {
        thread::sleep(next.saturating_duration_since(Instant::now()));
        let answer = request_tag(&mut peer, "STATUS", "STATUS")?;
        let watermark = answer
            .status_value("watermark")?
            .parse::<u64>()
            .map_err(|_| "STATUS contains an invalid watermark")?;
        let pid = answer
            .status_value("pid")?
            .parse::<u32>()
            .map_err(|_| "invalid service PID")?;
        if watermark < previous_watermark || previous_pid.is_some_and(|id| id != pid) {
            return Err(
                "status watermark regressed or process changed on the live connection".into(),
            );
        }
        previous_watermark = watermark;
        previous_pid = Some(pid);
        writeln!(
            output,
            "SAMPLE\t{sample}\t{}",
            started.elapsed().as_micros()
        )
        .map_err(|error| error.to_string())?;
        answer.print(output).map_err(|error| error.to_string())?;

        if let Some(key) = &key {
            let source = if config.pin { "pinned" } else { "current" };
            let read = peer.request(&format!("GET\t{source}\t{key}"))?;
            read.require_success()?;
            let read_watermark = read_watermark(&read)?;
            if !valid_read_watermark(read_watermark, watermark, pinned) {
                return Err("read watermark disagrees with the selected view".into());
            }
            read.print(output).map_err(|error| error.to_string())?;
        }
        if let Some(start_group) = after {
            after = Some(collect_groups(&mut peer, output, start_group)?);
        }
        next += interval;
    }
    if config.pin {
        request_tag(&mut peer, "UNPIN", "UNPINNED")?;
    }
    Ok(())
}

fn collect_groups(peer: &mut Peer, output: &mut impl Write, after: u64) -> Result<u64, String> {
    let answer = request_tag(peer, &format!("GROUPS\t{after}\t128"), "GROUPS")?;
    let lost = answer.status_value("window_gap")? == "1";
    let mut latest = after;
    for row in answer
        .rows
        .iter()
        .skip(1)
        .take_while(|row| row.as_str() != "END")
    {
        let fields = Reply {
            rows: vec![row.clone()],
        };
        let number = fields
            .status_value("number")?
            .parse::<u64>()
            .map_err(|_| "invalid sampled group number")?;
        if number <= latest || (latest != after || !lost) && number != latest + 1 {
            return Err("group history returned an unexpected sequence".into());
        }
        latest = number;
    }
    answer.print(output).map_err(|error| error.to_string())?;
    Ok(latest)
}

pub(super) struct WaitConfig {
    address: SocketAddr,
    ticket: Ticket,
    pub timeout_ms: u64,
    pub poll_ms: u64,
    pub key: Option<Vec<u8>>,
}

impl WaitConfig {
    pub fn new(address: SocketAddr, ticket: Ticket) -> Self {
        Self {
            address,
            ticket,
            timeout_ms: 2_000,
            poll_ms: 20,
            key: None,
        }
    }
}

pub(super) fn reconcile(config: &WaitConfig, output: &mut impl Write) -> Result<(), String> {
    if !(1..=120_000).contains(&config.timeout_ms)
        || !(1..=config.timeout_ms).contains(&config.poll_ms)
    {
        return Err(
            "reconcile timeout must be 1–120000 ms and poll interval must fit inside it".into(),
        );
    }
    let budget = Duration::from_millis(config.timeout_ms);
    let deadline = Instant::now() + budget;
    let mut peer = Peer::new(config.address, budget.min(Duration::from_secs(3)))?;
    let request = format!("TICKET\t{}", config.ticket);

    loop {
        let result = peer.request(&request)?;
        result.require_success()?;
        match result.tag() {
            "COMMITTED" => {
                let watermark = position(&result, 5)?;
                result.print(output).map_err(|error| error.to_string())?;
                if let Some(key) = &config.key {
                    let read = peer.request(&format!("GET\tcurrent\t{}", hex(key)))?;
                    read.require_success()?;
                    if read_watermark(&read)? < watermark {
                        return Err("read view predates the reconciled receipt".into());
                    }
                    read.print(output).map_err(|error| error.to_string())?;
                }
                return Ok(());
            }
            "TICKET" if result.header() == "TICKET\tpending" => {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    result.print(output).map_err(|error| error.to_string())?;
                    return Err(format!(
                        "ticket {} remained pending at timeout",
                        config.ticket
                    ));
                }
                thread::sleep(remaining.min(Duration::from_millis(config.poll_ms)));
            }
            "TICKET" => {
                result.print(output).map_err(|error| error.to_string())?;
                return Err(format!("ticket {} has no confirmed receipt", config.ticket));
            }
            _ => return Err(format!("unexpected ticket response {}", result.header())),
        }
    }
}

fn valid_read_watermark(observed: u64, current: u64, pinned: Option<u64>) -> bool {
    match pinned {
        Some(pinned) => observed == pinned,
        None => observed >= current,
    }
}

fn request_tag(peer: &mut Peer, command: &str, expected: &str) -> Result<Reply, String> {
    let answer = peer.request(command)?;
    answer.require_success()?;
    if answer.tag() != expected {
        return Err(format!("expected {expected}, received {}", answer.header()));
    }
    Ok(answer)
}

fn read_watermark(reply: &Reply) -> Result<u64, String> {
    if !matches!(reply.tag(), "VALUE" | "MISSING") {
        return Err(format!("unexpected row for GET: {}", reply.header()));
    }
    position(reply, 1)
}

fn position(reply: &Reply, index: usize) -> Result<u64, String> {
    reply
        .header()
        .split('\t')
        .nth(index)
        .ok_or("missing numeric response field")?
        .parse()
        .map_err(|_| "invalid numeric response field".into())
}
