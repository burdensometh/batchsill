use std::io::{self, BufReader};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use crate::gateway::{read_line, serve, ServerConfig, MAX_REQUEST_BYTES};

use super::audit::{self, AuditConfig};
use super::inspect::{self, Filter};
use super::load::{self, LoadConfig};
use super::observe::{self, WaitConfig, WatchConfig};
use super::snapshot::{self, Capture};
use super::transport::Peer;

pub fn run(args: impl Iterator<Item = String>) -> Result<(), String> {
    let mut args = Arguments(args);
    let command = args.next().unwrap_or_else(|| "help".into());
    match command.as_str() {
        "serve" => run_server(args),
        "call" => run_call(args),
        "session" => run_session(args),
        "inspect" => run_inspect(args),
        "load" => run_load(args),
        "watch" => run_watch(args),
        "reconcile" => run_reconcile(args),
        "audit" => run_audit(args),
        "snapshot" => run_snapshot(args),
        "diff" => run_diff(args),
        "help" | "--help" | "-h" => {
            args.end()?;
            println!("{USAGE}");
            Ok(())
        }
        _ => Err(format!("unknown command {command}; run batchsill help")),
    }
}

const USAGE: &str = "batchsill serve DIRECTORY [--data ADDRESS] [--control ADDRESS] [--faults]
  [--ordinary-ms N] [--rush-ms N] [--group-items N] [--group-bytes N]
  [--seats N] [--rush-seats N] [--backlog-bytes N] [--pins N] [--idle-ms N]
  [--data-sessions N] [--control-sessions N] [--rush-sessions N]
  [--rush-data ADDRESS|off] [--rush-port N]
  (the rush lane defaults to 127.0.0.1:7412; RUSH_LISTEN announces its bound address)
batchsill call ADDRESS COMMAND [FIELD ...]
batchsill session ADDRESS < tab-delimited-commands
batchsill inspect DIRECTORY [--from GROUP] [--through GROUP] [--ticket TICKET]
  [--key HEX] [--values] [--offset OFFSET] [--summary]
batchsill load ADDRESS RUN_ID [--workers N] [--per-worker N] [--rush-every N]
  [--operations N] [--value-bytes N] [--interval-ms N] [--verify-every N]
  [--timeout-ms N] [--trace]
batchsill watch ADDRESS [--samples N] [--interval-ms N] [--after GROUP]
  [--read-key HEX] [--pin]
batchsill audit DIRECTORY --receipts FILE [--receipts FILE ...] [--from GROUP] [--strict] [--details]
batchsill snapshot ADDRESS FILE [--lower HEX] [--upper HEX] [--page-size N]
batchsill diff LEFT RIGHT [--limit N]
batchsill reconcile ADDRESS TICKET [--timeout-ms N] [--poll-ms N] [--key HEX]
";

struct Arguments<I>(I);

impl<I: Iterator<Item = String>> Arguments<I> {
    fn next(&mut self) -> Option<String> {
        self.0.next()
    }

    fn required(&mut self, what: &str) -> Result<String, String> {
        self.next().ok_or_else(|| format!("missing {what}"))
    }

    fn parsed<T: std::str::FromStr>(&mut self, what: &str) -> Result<T, String> {
        self.required(what)?
            .parse()
            .map_err(|_| format!("invalid {what}"))
    }

    fn flag_arg<T: std::str::FromStr>(&mut self, option: &str) -> Result<T, String> {
        self.parsed(&format!("value after {option}"))
    }

    fn end(&mut self) -> Result<(), String> {
        if let Some(extra) = self.next() {
            return Err(format!("unexpected argument {extra}"));
        }
        Ok(())
    }
}

fn run_server<I: Iterator<Item = String>>(mut args: Arguments<I>) -> Result<(), String> {
    let root = PathBuf::from(args.required("store directory")?);
    let mut config = ServerConfig::default();
    // The standalone binary enables the reserved rush ingress on the
    // conventional third loopback port unless the operator opts out or
    // points it elsewhere (including an ephemeral port with 0).
    config.rush = Some(SocketAddr::from(([127, 0, 0, 1], 7412)));
    while let Some(option) = args.next() {
        match option.as_str() {
            "--data" => config.data = args.flag_arg(&option)?,
            "--control" => config.control = args.flag_arg(&option)?,
            "--rush-data" | "--rush-address" | "--rush-listen" | "--rush" => {
                let raw = args.required(&format!("address after {option}"))?;
                config.rush = parse_rush_address(&raw)?;
                config.rush_required = config.rush.is_some();
            }
            "--rush-port" => {
                let port: u16 = args.flag_arg(&option)?;
                config.rush = Some(SocketAddr::from(([127, 0, 0, 1], port)));
                config.rush_required = true;
            }
            "--faults" => config.engine.enable_faults = true,
            "--ordinary-ms" => config.engine.policy.ordinary_wait_ms = args.flag_arg(&option)?,
            "--rush-ms" => config.engine.policy.rush_wait_ms = args.flag_arg(&option)?,
            "--group-items" => config.engine.policy.group_items = args.flag_arg(&option)?,
            "--group-bytes" => config.engine.policy.group_bytes = args.flag_arg(&option)?,
            "--seats" => config.engine.seats = args.flag_arg(&option)?,
            "--rush-seats" => config.engine.rush_seats = args.flag_arg(&option)?,
            "--backlog-bytes" => config.engine.backlog_bytes = args.flag_arg(&option)?,
            "--pins" => config.engine.pin_limit = args.flag_arg(&option)?,
            "--data-sessions" => config.data_sessions = args.flag_arg(&option)?,
            "--control-sessions" => config.control_sessions = args.flag_arg(&option)?,
            "--rush-sessions" => config.rush_sessions = args.flag_arg(&option)?,
            "--idle-ms" => config.idle = Duration::from_millis(args.flag_arg(&option)?),
            _ => return Err(format!("unknown serve option {option}")),
        }
    }
    serve(&root, config)
}

fn parse_rush_address(raw: &str) -> Result<Option<SocketAddr>, String> {
    match raw {
        "off" | "none" | "disabled" | "-" => Ok(None),
        _ => {
            // Accept a bare port as 127.0.0.1:<port> for convenience.
            let address = if raw.contains(':') {
                raw.parse::<SocketAddr>()
                    .map_err(|error| format!("invalid rush listener address {raw}: {error}"))?
            } else {
                let port: u16 = raw
                    .parse()
                    .map_err(|_| format!("invalid rush listener port {raw}"))?;
                SocketAddr::from(([127, 0, 0, 1], port))
            };
            if !address.ip().is_loopback() {
                return Err("rush listener must use a loopback interface".into());
            }
            Ok(Some(address))
        }
    }
}

fn run_call<I: Iterator<Item = String>>(mut args: Arguments<I>) -> Result<(), String> {
    let address = args.parsed("service address")?;
    let command = args.required("protocol command")?;
    let mut fields = vec![command];
    fields.extend(args.0);
    if fields.iter().any(|field| field.contains('\t')) {
        return Err("pass each protocol field as a separate argument".into());
    }
    let mut peer = Peer::new(address, Duration::from_secs(90))?;
    let response = peer.request(&fields.join("\t"))?;
    response
        .print(&mut io::stdout().lock())
        .map_err(|error| error.to_string())?;
    if response
        .rows
        .last()
        .is_some_and(|line| line.starts_with("ERR\t"))
    {
        return Err("server rejected the command".into());
    }
    Ok(())
}

fn run_session<I: Iterator<Item = String>>(mut args: Arguments<I>) -> Result<(), String> {
    let address = args.parsed("service address")?;
    args.end()?;
    let mut input = BufReader::new(io::stdin().lock());
    let mut output = io::stdout().lock();
    let mut peer = Peer::new(address, Duration::from_secs(90))?;
    let mut buffer = Vec::new();
    while read_line(&mut input, &mut buffer, MAX_REQUEST_BYTES)
        .map_err(|error| error.to_string())?
    {
        if buffer.is_empty() || buffer.first() == Some(&b'#') {
            continue;
        }
        let line = std::str::from_utf8(&buffer).map_err(|_| "session request is not UTF-8")?;
        let response = peer.request(line)?;
        response
            .print(&mut output)
            .map_err(|error| error.to_string())?;
        if response.tag() == "BYE" {
            break;
        }
    }
    Ok(())
}

fn run_inspect<I: Iterator<Item = String>>(mut args: Arguments<I>) -> Result<(), String> {
    let root = PathBuf::from(args.required("store directory")?);
    let mut filter = Filter::default();
    while let Some(option) = args.next() {
        match option.as_str() {
            "--from" => filter.from = Some(args.flag_arg(&option)?),
            "--through" => filter.through = Some(args.flag_arg(&option)?),
            "--ticket" => {
                filter.ticket = Some(crate::model::Ticket::new(args.required("ticket")?)?)
            }
            "--key" => filter.key = Some(inspect::parse_key(&args.required("key")?)?),
            "--values" => filter.values = true,
            "--offset" => filter.offset = Some(args.flag_arg(&option)?),
            "--summary" => filter.summary = true,
            _ => return Err(format!("unknown inspect option {option}")),
        }
    }
    inspect::print(&root, &filter, &mut io::stdout().lock())
}

fn run_load<I: Iterator<Item = String>>(mut args: Arguments<I>) -> Result<(), String> {
    let address = args.parsed("data endpoint")?;
    let run_id = args.required("unique load run identifier")?;
    let mut config = LoadConfig::new(address, run_id);
    while let Some(option) = args.next() {
        match option.as_str() {
            "--workers" => config.workers = args.flag_arg(&option)?,
            "--per-worker" => config.per_worker = args.flag_arg(&option)?,
            "--rush-every" => config.rush_every = args.flag_arg(&option)?,
            "--operations" => config.operations = args.flag_arg(&option)?,
            "--value-bytes" => config.value_bytes = args.flag_arg(&option)?,
            "--interval-ms" => config.interval_ms = args.flag_arg(&option)?,
            "--verify-every" => config.verify_every = args.flag_arg(&option)?,
            "--timeout-ms" => config.timeout_ms = args.flag_arg(&option)?,
            "--trace" => config.trace = true,
            _ => return Err(format!("unknown load option {option}")),
        }
    }
    load::run(&config, &mut io::stdout().lock())
}

fn run_watch<I: Iterator<Item = String>>(mut args: Arguments<I>) -> Result<(), String> {
    let address = args.parsed("service address")?;
    let mut config = WatchConfig::new(address);
    while let Some(option) = args.next() {
        match option.as_str() {
            "--samples" => config.samples = args.flag_arg(&option)?,
            "--interval-ms" => config.interval_ms = args.flag_arg(&option)?,
            "--after" => config.after = Some(args.flag_arg(&option)?),
            "--read-key" => config.key = Some(inspect::parse_key(&args.required("read key")?)?),
            "--pin" => config.pin = true,
            _ => return Err(format!("unknown watch option {option}")),
        }
    }
    observe::watch(&config, &mut io::stdout().lock())
}

fn run_audit<I: Iterator<Item = String>>(mut args: Arguments<I>) -> Result<(), String> {
    let root = PathBuf::from(args.required("store directory")?);
    let mut config = AuditConfig::default();
    while let Some(option) = args.next() {
        match option.as_str() {
            "--receipts" => config
                .inputs
                .push(PathBuf::from(args.required("receipts file")?)),
            "--from" => config.from_group = args.flag_arg(&option)?,
            "--strict" => config.strict = true,
            "--details" => config.details = true,
            _ => return Err(format!("unknown audit option {option}")),
        }
    }
    audit::run(&root, &config, &mut io::stdout().lock())
}

fn run_snapshot<I: Iterator<Item = String>>(mut args: Arguments<I>) -> Result<(), String> {
    let address = args.parsed("data endpoint")?;
    let mut config = Capture::new(address, PathBuf::from(args.required("snapshot path")?));
    while let Some(option) = args.next() {
        match option.as_str() {
            "--lower" => config.lower = Some(inspect::parse_key(&args.required("lower key")?)?),
            "--upper" => config.upper = Some(inspect::parse_key(&args.required("upper key")?)?),
            "--page-size" => config.batch = args.flag_arg(&option)?,
            _ => return Err(format!("unknown snapshot option {option}")),
        }
    }
    snapshot::capture(&config, &mut io::stdout().lock())
}

fn run_diff<I: Iterator<Item = String>>(mut args: Arguments<I>) -> Result<(), String> {
    let left = PathBuf::from(args.required("left snapshot")?);
    let right = PathBuf::from(args.required("right snapshot")?);
    let mut limit = 50;
    if let Some(flag) = args.next() {
        if flag != "--limit" {
            return Err(format!("unknown diff option {flag}"));
        }
        limit = args.flag_arg(&flag)?;
    }
    args.end()?;
    snapshot::compare(&left, &right, limit, &mut io::stdout().lock())
}

fn run_reconcile<I: Iterator<Item = String>>(mut args: Arguments<I>) -> Result<(), String> {
    let address = args.parsed("service address")?;
    let ticket = crate::model::Ticket::new(args.required("ticket")?)?;
    let mut config = WaitConfig::new(address, ticket);
    while let Some(option) = args.next() {
        match option.as_str() {
            "--timeout-ms" => config.timeout_ms = args.flag_arg(&option)?,
            "--poll-ms" => config.poll_ms = args.flag_arg(&option)?,
            "--key" => config.key = Some(inspect::parse_key(&args.required("read key")?)?),
            _ => return Err(format!("unknown reconcile option {option}")),
        }
    }
    observe::reconcile(&config, &mut io::stdout().lock())
}
