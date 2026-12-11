use std::io::Write;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use super::replica::{parse_stream, ReplicaStore, StreamedGroup};
use super::transport::Peer;

pub struct ReplicateConfig {
    pub address: SocketAddr,
    pub name: String,
    pub replica_dir: PathBuf,
    pub batch: usize,
    pub poll_ms: u64,
    pub idle_polls: usize,
}

impl ReplicateConfig {
    pub fn new(address: SocketAddr, name: String, replica_dir: PathBuf) -> Self {
        Self {
            address,
            name,
            replica_dir,
            batch: 16,
            poll_ms: 100,
            idle_polls: 50,
        }
    }
}

pub fn run(config: &ReplicateConfig, output: &mut impl Write) -> Result<(), String> {
    let mut store = ReplicaStore::open(&config.replica_dir)?;
    let mut peer = Peer::new(config.address, Duration::from_secs(90))?;

    let reply = peer.request(&format!("SUBSCRIBE\t{}", config.name))?;
    reply.require_success()?;
    let subscribed = reply.header().split('\t').collect::<Vec<_>>();
    let server_cursor: u64 = subscribed
        .get(2)
        .and_then(|value| value.parse().ok())
        .ok_or("SUBSCRIBE reply is missing the durable cursor")?;
    if server_cursor > store.published() {
        return Err(format!(
            "service holds cursor {server_cursor} but the local replica only reached group {}",
            store.published()
        ));
    }
    if server_cursor < store.published() {
        // A lost acknowledgement after a durable local append: re-acknowledge
        // every locally durable group before pulling anything new.
        for group in server_cursor + 1..=store.published() {
            let reply = peer.request(&format!("ACK\t{}\t{group}", config.name))?;
            reply.require_success()?;
        }
        writeln!(
            output,
            "RECOVERED\tname={}\tgroup={}",
            config.name,
            store.published()
        )
        .map_err(|error| error.to_string())?;
    }

    let mut idle = 0;
    loop {
        let reply = peer.request(&format!(
            "PULL\t{}\t{}",
            config.name, config.batch
        ))?;
        reply.require_success()?;
        let groups = parse_stream(&reply.rows)?;
        if groups.is_empty() {
            idle += 1;
            if idle >= config.idle_polls {
                writeln!(
                    output,
                    "IDLE\tname={}\tgroup={}",
                    config.name,
                    store.published()
                )
                .map_err(|error| error.to_string())?;
                return Ok(());
            }
            std::thread::sleep(Duration::from_millis(config.poll_ms));
            continue;
        }
        idle = 0;

        for streamed in groups {
            apply_group(&mut store, &mut peer, config, streamed, output)?;
        }
    }
}

fn apply_group(
    store: &mut ReplicaStore,
    peer: &mut Peer,
    config: &ReplicateConfig,
    streamed: StreamedGroup,
    output: &mut impl Write,
) -> Result<(), String> {
    let group = store.assemble(streamed.number, streamed.first, streamed.proposals)?;
    if group.watermark() != streamed.watermark {
        return Err(format!(
            "stream watermark {} does not match reconstructed group {}",
            streamed.watermark,
            group.watermark()
        ));
    }
    store.append(&group)?;
    // The frame is durable locally before the service advances its cursor.
    let reply = peer.request(&format!(
        "ACK\t{}\t{}",
        config.name, group.number()
    ))?;
    reply.require_success()?;
    writeln!(
        output,
        "REPLICA\tname={}\tgroup={}\tfirst={}\twatermark={}",
        config.name,
        group.number(),
        group.first(),
        group.watermark()
    )
    .map_err(|error| error.to_string())
}
