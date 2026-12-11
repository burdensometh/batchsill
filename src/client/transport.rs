use std::io::{self, BufReader, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::Duration;

use crate::gateway::{read_line, MAX_REQUEST_BYTES, MAX_RESPONSE_LINE_BYTES};

const MAX_REPLY_ROWS: usize = 4096;

#[derive(Clone, Debug)]
pub(super) struct Reply {
    pub rows: Vec<String>,
}

impl Reply {
    pub fn header(&self) -> &str {
        &self.rows[0]
    }

    pub fn tag(&self) -> &str {
        self.header().split('\t').next().unwrap_or_default()
    }

    pub fn require_success(&self) -> Result<(), String> {
        if self.tag() == "ERR" {
            Err(self.header().to_owned())
        } else {
            Ok(())
        }
    }

    pub fn print(&self, output: &mut impl Write) -> io::Result<()> {
        for row in &self.rows {
            writeln!(output, "{row}")?;
        }
        output.flush()
    }

    pub fn status_value(&self, name: &str) -> Result<&str, String> {
        self.header()
            .split('\t')
            .skip(1)
            .find_map(|field| {
                let (key, value) = field.split_once('=')?;
                (key == name).then_some(value)
            })
            .ok_or_else(|| format!("server response lacks {name}"))
    }
}

pub(super) struct Peer {
    channel: BufReader<TcpStream>,
    buffer: Vec<u8>,
}

impl Peer {
    pub fn new(address: SocketAddr, timeout: Duration) -> Result<Self, String> {
        if !address.ip().is_loopback() {
            return Err("client endpoint must use a loopback interface".into());
        }
        let stream = TcpStream::connect_timeout(&address, timeout)
            .map_err(|error| format!("connect to {address}: {error}"))?;
        stream
            .set_nodelay(true)
            .map_err(io_error("configure socket"))?;
        stream
            .set_read_timeout(Some(timeout))
            .map_err(io_error("set read timeout"))?;
        stream
            .set_write_timeout(Some(timeout))
            .map_err(io_error("set write timeout"))?;
        Ok(Self {
            channel: BufReader::new(stream),
            buffer: Vec::new(),
        })
    }

    pub fn request(&mut self, request: &str) -> Result<Reply, String> {
        self.send(request)?;
        let first = self.row()?;
        let tag = first.split('\t').next().unwrap_or_default().to_owned();
        if tag == "QUEUED" {
            return Ok(Reply {
                rows: vec![first, self.row()?],
            });
        }

        let multiline = matches!(tag.as_str(), "PAGE" | "METRICS" | "GROUPS" | "BATCH");
        let mut rows = vec![first];
        if multiline {
            if tag == "BATCH" {
                // The header carries the exact number of STREAM ... END groups
                // in this reply. A zero count means the reply is one line.
                let expected = rows[0]
                    .split('\t')
                    .nth(1)
                    .and_then(|value| value.parse::<usize>().ok())
                    .ok_or("malformed BATCH header")?;
                let mut seen = 0usize;
                while seen < expected {
                    if rows.len() >= MAX_REPLY_ROWS {
                        return Err("multiline reply exceeds its row limit".into());
                    }
                    let row = self.row()?;
                    if row.split('\t').next().unwrap_or_default() == "END" {
                        seen += 1;
                    }
                    rows.push(row);
                }
            } else {
                loop {
                    if rows.len() >= MAX_REPLY_ROWS {
                        return Err("multiline reply exceeds its row limit".into());
                    }
                    let row = self.row()?;
                    let done = row == "END";
                    rows.push(row);
                    if done {
                        break;
                    }
                }
            }
        }
        Ok(Reply { rows })
    }

    pub fn submit(&mut self, request: &str, ticket: &str) -> Result<Commit, String> {
        self.send(request)?;
        let mut response = self.row()?;
        let accepted = response.starts_with("QUEUED\t");
        if let Some(returned) = response.strip_prefix("QUEUED\t") {
            if returned != ticket {
                return Err(format!("server seated {returned} for request {ticket}"));
            }
            response = self.row().map_err(|problem| {
                format!("outcome unknown for seated ticket {ticket}: {problem}")
            })?;
        }
        Commit::parse(&response, ticket, accepted)
    }

    pub fn send(&mut self, request: &str) -> Result<(), String> {
        if request.is_empty()
            || request.len() > MAX_REQUEST_BYTES
            || !request
                .bytes()
                .all(|b| b == b'\t' || (b' '..=b'~').contains(&b))
        {
            return Err("request must be one bounded printable ASCII line".into());
        }
        let socket = self.channel.get_mut();
        socket
            .write_all(request.as_bytes())
            .map_err(io_error("send request"))?;
        socket.write_all(b"\n").map_err(io_error("finish request"))
    }

    fn row(&mut self) -> Result<String, String> {
        let present = read_line(&mut self.channel, &mut self.buffer, MAX_RESPONSE_LINE_BYTES)
            .map_err(io_error("read server response"))?;
        if !present {
            return Err("server closed the connection before replying".into());
        }
        std::str::from_utf8(&self.buffer)
            .map(str::to_owned)
            .map_err(|_| "server reply was not valid UTF-8".into())
    }
}

fn io_error(action: &'static str) -> impl FnOnce(io::Error) -> String {
    move |problem| format!("{action}: {problem}")
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct Commit {
    pub seated: bool,
    pub replay: bool,
    pub sequence: u64,
    pub group: u64,
    pub watermark: u64,
}

impl Commit {
    fn parse(response: &str, ticket: &str, seated: bool) -> Result<Self, String> {
        let fields: Vec<&str> = response.split('\t').collect();
        match fields.as_slice() {
            [tag @ ("COMMITTED" | "REPLAY"), returned, "ordinary" | "rush", sequence, group, watermark] =>
            {
                if *returned != ticket {
                    return Err(format!("server returned ticket {returned} for {ticket}"));
                }
                let sequence = decimal(sequence, "sequence")?;
                let group = decimal(group, "group")?;
                let watermark = decimal(watermark, "watermark")?;
                if sequence == 0 || group == 0 || sequence > watermark {
                    return Err(format!("impossible committed receipt for {ticket}"));
                }
                Ok(Self {
                    seated,
                    replay: *tag == "REPLAY",
                    sequence,
                    group,
                    watermark,
                })
            }
            ["ERR", ..] => Err(format!("{ticket}: {response}")),
            _ => Err(format!("unexpected receipt for {ticket}: {response}")),
        }
    }
}

fn decimal(raw: &str, field: &str) -> Result<u64, String> {
    raw.parse()
        .map_err(|_| format!("invalid {field} in server response"))
}
