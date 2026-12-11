use std::io::{self, BufReader, BufWriter, Write};
use std::net::TcpStream;
use std::sync::Arc;

use crate::batching::{Engine, Submission};
use crate::catalog::{Pin, View};

use super::control;
use super::framing::{read_line, MAX_REQUEST_BYTES};
use super::protocol::{Request, Source};
use super::reply;

#[derive(Clone, Copy)]
pub(super) enum Port {
    Data,
    Control,
}

pub(super) fn session(stream: TcpStream, engine: &Engine, port: Port) -> io::Result<()> {
    let mut reader = BufReader::new(&stream);
    let mut writer = BufWriter::new(&stream);
    let mut input = Vec::new();
    let mut pin = None;
    loop {
        match read_line(&mut reader, &mut input, MAX_REQUEST_BYTES) {
            Ok(false) => return Ok(()),
            Err(error) if error.kind() == io::ErrorKind::InvalidData => {
                reply::error(&mut writer, "FRAME", &error.to_string())?;
                return writer.flush();
            }
            Err(error) => return Err(error),
            Ok(true) => {}
        }

        let request = match Request::parse(&input) {
            Ok(request) => request,
            Err(message) => {
                reply::error(&mut writer, "INPUT", &message)?;
                writer.flush()?;
                continue;
            }
        };
        if !dispatch(&mut writer, engine, port, &mut pin, request)? {
            return writer.flush();
        }
        writer.flush()?;
    }
}

fn dispatch(
    writer: &mut impl Write,
    engine: &Engine,
    port: Port,
    pin: &mut Option<Pin>,
    request: Request,
) -> io::Result<bool> {
    match request {
        Request::Ping => writeln!(writer, "PONG\t1")?,
        Request::Quit => {
            writeln!(writer, "BYE")?;
            return Ok(false);
        }
        Request::Put(_) if matches!(port, Port::Control) => {
            reply::error(
                writer,
                "PORT",
                "submit transactions through the data listener",
            )?;
        }
        Request::Put(proposal) => {
            let ticket = proposal.ticket().clone();
            match engine.submit(proposal) {
                Submission::Known(outcome) => reply::outcome(writer, outcome)?,
                Submission::Pending(pending) => {
                    writeln!(writer, "QUEUED\t{ticket}")?;
                    writer.flush()?;
                    reply::outcome(writer, pending.wait())?;
                }
            }
        }
        Request::Ticket(ticket) => reply::lookup(writer, engine.record(&ticket))?,
        Request::Get { source, key } => match view(engine, pin, source) {
            Ok(view) => reply::read(writer, &view, &key)?,
            Err(message) => reply::error(writer, "PIN", message)?,
        },
        Request::Page { source, range } => match view(engine, pin, source) {
            Ok(view) => reply::page(writer, view.page(&range))?,
            Err(message) => reply::error(writer, "PIN", message)?,
        },
        Request::Pin if pin.is_some() => {
            reply::error(writer, "PIN", "session already owns a snapshot")?
        }
        Request::Pin => match engine.catalog().pin() {
            Ok(snapshot) => {
                writeln!(
                    writer,
                    "PINNED\t{}\t{}",
                    snapshot.watermark(),
                    snapshot.group()
                )?;
                *pin = Some(snapshot);
            }
            Err(message) => reply::error(writer, "PIN", &message)?,
        },
        Request::Unpin if pin.is_none() => reply::error(writer, "PIN", "session has no snapshot")?,
        Request::Unpin => {
            *pin = None;
            writeln!(writer, "UNPINNED")?;
        }
        Request::Status => control::status(writer, engine)?,
        Request::Recovery => control::recovery(writer, engine)?,
        Request::Policy => control::policy(writer, engine.revision())?,
        Request::Metrics => control::metrics(writer, engine)?,
        Request::Groups { after, limit } => control::groups(writer, engine, after, limit)?,
        Request::Fault => control::fault(writer, engine)?,
        Request::Cutoff => {
            // Take the boundary and block this session until every covered
            // transaction is durable and published, or the writer fails.
            let outcome = match engine.cutoff() {
                crate::batching::CutoffSubmission::Known(outcome) => outcome,
                crate::batching::CutoffSubmission::Pending(pending) => pending.wait(),
            };
            reply::cutoff(writer, outcome.receipt())?;
        }
        Request::CutoffBegin => {
            let receipt = engine.cutoff_begin();
            reply::cutoff(writer, &receipt)?;
        }
        Request::CutoffQuery { id } => match engine.cutoff_record(id) {
            Some(receipt) => reply::cutoff(writer, &receipt)?,
            None => reply::error(writer, "CUTOFF", &format!("unknown cutoff {id}"))?,
        },
        Request::Cutoffs { limit } => control::cutoffs(writer, engine, limit)?,
        Request::SetPolicy { .. } | Request::Arm { .. } | Request::Release { .. }
            if matches!(port, Port::Data) =>
        {
            reply::error(
                writer,
                "PORT",
                "mutating controls require the control listener",
            )?;
        }
        Request::SetPolicy { expected, policy } => match engine.set_policy(expected, policy) {
            Ok(revision) => control::policy(writer, revision)?,
            Err(message) => reply::error(writer, "POLICY", &message)?,
        },
        Request::Arm { fault, hold } => match engine.faults().arm(fault, hold) {
            Ok(gate) => writeln!(writer, "ARMED\t{}\t{}", gate.generation, gate.fault.name())?,
            Err(message) => reply::error(writer, "FAULT", &message)?,
        },
        Request::Release { generation } => match engine.faults().release(generation) {
            Ok(()) => writeln!(writer, "RELEASED\t{generation}")?,
            Err(message) => reply::error(writer, "FAULT", &message)?,
        },
    }
    Ok(true)
}

fn view(engine: &Engine, pin: &Option<Pin>, source: Source) -> Result<Arc<View>, &'static str> {
    match source {
        Source::Current => Ok(engine.catalog().view()),
        Source::Pinned => pin
            .as_ref()
            .map(Pin::snapshot)
            .ok_or("session has no snapshot"),
    }
}
