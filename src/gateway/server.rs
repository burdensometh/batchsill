use std::io::{self, Write};
use std::net::{SocketAddr, TcpListener};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use crate::batching::{Config, Engine, Runtime};

use super::session::{session, Port};

#[derive(Clone, Copy, Debug)]
pub struct ServerConfig {
    pub engine: Config,
    pub data: SocketAddr,
    pub control: SocketAddr,
    pub data_sessions: usize,
    pub control_sessions: usize,
    pub idle: Duration,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            engine: Config::default(),
            data: SocketAddr::from(([127, 0, 0, 1], 7410)),
            control: SocketAddr::from(([127, 0, 0, 1], 7411)),
            data_sessions: 64,
            control_sessions: 8,
            idle: Duration::from_secs(120),
        }
    }
}

pub fn serve(root: &Path, config: ServerConfig) -> Result<(), String> {
    if !config.data.ip().is_loopback() || !config.control.ip().is_loopback() {
        return Err("both service listeners must use a loopback interface".into());
    }
    if !(1..=256).contains(&config.data_sessions) || !(1..=32).contains(&config.control_sessions) {
        return Err("session limits must be 1–256 for data and 1–32 for control".into());
    }
    if config.idle.is_zero() || config.idle > Duration::from_secs(3_600) {
        return Err("idle timeout must be positive and at most one hour".into());
    }

    let data = bind(config.data, "data")?;
    let control = bind(config.control, "control")?;
    let data_address = data.local_addr().map_err(|e| e.to_string())?;
    let control_address = control.local_addr().map_err(|e| e.to_string())?;
    let runtime = Runtime::open(root, config.engine)?;
    let engine = runtime.engine();

    let control_engine = Arc::clone(&engine);
    thread::Builder::new()
        .name("batchsill-control".into())
        .spawn(move || {
            if let Err(error) = listen(
                control,
                control_engine,
                Port::Control,
                config.control_sessions,
                config.idle,
            ) {
                eprintln!("control listener stopped: {error}");
            }
        })
        .map_err(|error| format!("start control listener: {error}"))?;

    println!(
        "LISTEN\t{data_address}\t{control_address}\t{}",
        std::process::id()
    );
    io::stdout()
        .flush()
        .map_err(|error| format!("write readiness address: {error}"))?;
    listen(data, engine, Port::Data, config.data_sessions, config.idle)
        .map_err(|error| format!("data listener stopped: {error}"))
}

fn bind(address: SocketAddr, role: &str) -> Result<TcpListener, String> {
    TcpListener::bind(address).map_err(|error| format!("bind {role} listener {address}: {error}"))
}

fn listen(
    listener: TcpListener,
    engine: Arc<Engine>,
    role: Port,
    limit: usize,
    idle: Duration,
) -> io::Result<()> {
    let sessions = Arc::new(AtomicUsize::new(0));
    loop {
        let mut stream = match listener.accept() {
            Ok((stream, _)) => stream,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        };
        stream.set_nodelay(true)?;
        stream.set_write_timeout(Some(idle.min(Duration::from_secs(10))))?;
        let Some(permit) = Permit::acquire(&sessions, limit) else {
            let _ = stream.set_write_timeout(Some(Duration::from_millis(100)));
            let _ = writeln!(
                stream,
                "ERR\tSESSION_LIMIT\tlistener connection limit reached"
            );
            continue;
        };
        stream.set_read_timeout(Some(idle))?;
        let instance = Arc::clone(&engine);
        if let Err(error) = thread::Builder::new()
            .name("batchsill-session".into())
            .spawn(move || {
                let _permit = permit;
                if let Err(error) = session(stream, &instance, role) {
                    report_session_error(error);
                }
            })
        {
            eprintln!("session thread was unavailable: {error}");
        }
    }
}

fn report_session_error(error: io::Error) {
    if !matches!(
        error.kind(),
        io::ErrorKind::UnexpectedEof
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::BrokenPipe
            | io::ErrorKind::WouldBlock
            | io::ErrorKind::TimedOut
    ) {
        eprintln!("session closed: {error}");
    }
}

struct Permit(Arc<AtomicUsize>);

impl Permit {
    fn acquire(counter: &Arc<AtomicUsize>, limit: usize) -> Option<Self> {
        counter
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |count| {
                (count < limit).then_some(count + 1)
            })
            .ok()?;
        Some(Self(Arc::clone(counter)))
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}
