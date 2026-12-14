//! `deshred`: raw Solana shreds in (UDP), Jito ShredStream-compatible entry
//! batches out (gRPC `ShredstreamProxy.SubscribeEntries`, and/or JSON lines on
//! stdout).

use std::{
    io::{ErrorKind, Write as _},
    net::{SocketAddr, UdpSocket},
    pin::Pin,
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::Context as _;
use clap::Parser;
use deshred::{DeshredStats, Deshredder, EntryBatch};
use socket2::{Domain, Protocol, Socket, Type};
use tokio::sync::broadcast;
use tokio_stream::{
    wrappers::{errors::BroadcastStreamRecvError, BroadcastStream},
    Stream, StreamExt as _,
};
use tonic::{Request, Response, Status};
use tracing::{info, warn};

#[allow(clippy::all, clippy::pedantic)]
mod proto {
    include!("generated/shredstream.rs");
}

use proto::shredstream_proxy_server::{ShredstreamProxy, ShredstreamProxyServer};

/// Raw Solana shreds in, Jito ShredStream-compatible entry batches out.
#[derive(Parser, Debug)]
#[command(version, about)]
struct Args {
    /// UDP address to receive raw shreds on.
    #[arg(long, env = "DESHRED_UDP", default_value = "0.0.0.0:20000")]
    udp: SocketAddr,

    /// gRPC address serving `shredstream.ShredstreamProxy/SubscribeEntries`.
    #[arg(long, env = "DESHRED_GRPC", default_value = "127.0.0.1:9999")]
    grpc: SocketAddr,

    /// Do not start the gRPC server.
    #[arg(long)]
    no_grpc: bool,

    /// Print one JSON object per completed entry batch on stdout.
    #[arg(long)]
    jsonl: bool,

    /// Slots kept in memory behind the highest slot seen.
    #[arg(long, default_value_t = 32)]
    keep_slots: u64,

    /// UDP receive buffer to request, in bytes (capped by the OS, e.g.
    /// `net.core.rmem_max` on Linux).
    #[arg(long, default_value_t = 128 * 1024 * 1024)]
    recv_buffer: usize,

    /// Batches buffered per subscriber before a slow one starts skipping.
    #[arg(long, default_value_t = 4096)]
    channel: usize,

    /// Seconds between stats lines on stderr (0 = never).
    #[arg(long, default_value_t = 30)]
    stats_secs: u64,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();
    let args = Args::parse();
    if args.no_grpc && !args.jsonl {
        anyhow::bail!("nothing to output: pass --jsonl or drop --no-grpc");
    }

    let (tx, _) = broadcast::channel::<Arc<EntryBatch>>(args.channel.max(1));
    let sock = bind_udp(args.udp, args.recv_buffer)?;
    info!(udp = %args.udp, "receiving shreds");
    {
        let tx = tx.clone();
        let keep = args.keep_slots;
        let every = Duration::from_secs(args.stats_secs);
        std::thread::Builder::new()
            .name("deshred-recv".into())
            .spawn(move || receive(sock, keep, tx, every))
            .context("spawn receive thread")?;
    }

    if args.jsonl {
        let rx = tx.subscribe();
        tokio::spawn(write_jsonl(rx));
    }

    if args.no_grpc {
        tokio::signal::ctrl_c().await?;
    } else {
        info!(grpc = %args.grpc, "serving ShredstreamProxy.SubscribeEntries");
        tonic::transport::Server::builder()
            .add_service(ShredstreamProxyServer::new(Service { tx }))
            .serve_with_shutdown(args.grpc, async {
                let _ = tokio::signal::ctrl_c().await;
            })
            .await
            .context("gRPC server")?;
    }
    info!("shutting down");
    Ok(())
}

fn bind_udp(addr: SocketAddr, recv_buffer: usize) -> anyhow::Result<UdpSocket> {
    let s = Socket::new(Domain::for_address(addr), Type::DGRAM, Some(Protocol::UDP))
        .context("create UDP socket")?;
    if let Err(e) = s.set_recv_buffer_size(recv_buffer) {
        warn!(%e, recv_buffer, "could not set the UDP receive buffer");
    }
    s.bind(&addr.into())
        .with_context(|| format!("bind UDP {addr}"))?;
    if let Ok(got) = s.recv_buffer_size() {
        info!(requested = recv_buffer, granted = got, "UDP receive buffer");
    }
    let s: UdpSocket = s.into();
    // Wake up now and then so stats are logged even when the feed is silent.
    s.set_read_timeout(Some(Duration::from_secs(1)))?;
    Ok(s)
}

/// The hot loop: one thread owns the socket and the deshredder.
fn receive(
    sock: UdpSocket,
    keep_slots: u64,
    tx: broadcast::Sender<Arc<EntryBatch>>,
    stats_every: Duration,
) {
    let mut d = Deshredder::new(keep_slots);
    // A shred is at most 1228 bytes (plus an optional repair nonce).
    let mut buf = [0u8; 2048];
    let mut last = Instant::now();
    let mut prev = DeshredStats::default();
    loop {
        match sock.recv(&mut buf) {
            Ok(n) => {
                for batch in d.push(&buf[..n]) {
                    // No subscriber is not an error.
                    let _ = tx.send(Arc::new(batch));
                }
            }
            Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {}
            Err(e) => {
                warn!(%e, "UDP receive failed");
                std::thread::sleep(Duration::from_millis(100));
            }
        }
        if !stats_every.is_zero() && last.elapsed() >= stats_every {
            log_stats(&prev, &d.stats, last.elapsed(), d.slots_held());
            prev = d.stats;
            last = Instant::now();
        }
    }
}

fn log_stats(prev: &DeshredStats, now: &DeshredStats, elapsed: Duration, slots_held: usize) {
    let secs = elapsed.as_secs_f64().max(f64::EPSILON);
    let d = |a: u64, b: u64| a.saturating_sub(b);
    info!(
        shreds_per_s = (d(now.shreds, prev.shreds) as f64 / secs).round(),
        batches = d(now.batches, prev.batches),
        batch_bytes = d(now.batch_bytes, prev.batch_bytes),
        recovered_shreds = d(now.recovered_data_shreds, prev.recovered_data_shreds),
        recovery_failures = d(now.recovery_failures, prev.recovery_failures),
        bad = d(now.bad_shreds, prev.bad_shreds),
        duplicate = d(now.duplicate_shreds, prev.duplicate_shreds),
        late = d(now.late_shreds, prev.late_shreds),
        incomplete_slots = d(now.incomplete_slots, prev.incomplete_slots),
        slots_held,
        "stats"
    );
}

struct Service {
    tx: broadcast::Sender<Arc<EntryBatch>>,
}

type EntryStream = Pin<Box<dyn Stream<Item = Result<proto::Entry, Status>> + Send + 'static>>;

#[tonic::async_trait]
impl ShredstreamProxy for Service {
    type SubscribeEntriesStream = EntryStream;

    async fn subscribe_entries(
        &self,
        request: Request<proto::SubscribeEntriesRequest>,
    ) -> Result<Response<Self::SubscribeEntriesStream>, Status> {
        let peer = request
            .remote_addr()
            .map_or_else(|| "unknown".to_string(), |a| a.to_string());
        info!(%peer, "subscriber connected");
        let stream = BroadcastStream::new(self.tx.subscribe()).filter_map(move |r| match r {
            Ok(b) => Some(Ok(proto::Entry {
                slot: b.slot,
                entries: b.bytes.clone(),
            })),
            Err(BroadcastStreamRecvError::Lagged(n)) => {
                warn!(%peer, skipped = n, "subscriber too slow; batches skipped");
                None
            }
        });
        Ok(Response::new(Box::pin(stream)))
    }
}

async fn write_jsonl(mut rx: broadcast::Receiver<Arc<EntryBatch>>) {
    loop {
        let b = match rx.recv().await {
            Ok(b) => b,
            Err(broadcast::error::RecvError::Lagged(n)) => {
                warn!(skipped = n, "stdout too slow; batches skipped");
                continue;
            }
            Err(broadcast::error::RecvError::Closed) => return,
        };
        let line = batch_json(&b).to_string();
        let mut out = std::io::stdout().lock();
        if writeln!(out, "{line}").is_err() {
            // stdout closed (e.g. `| head`): stop writing.
            return;
        }
    }
}

fn batch_json(b: &EntryBatch) -> serde_json::Value {
    #[allow(unused_mut)]
    let mut v = serde_json::json!({
        "slot": b.slot,
        "start_index": b.start_index,
        "end_index": b.end_index,
        "bytes": b.bytes.len(),
        "recovered": b.recovered,
    });
    #[cfg(feature = "decode")]
    {
        let d = deshred::entries::decode_entries(&b.bytes);
        let txs: Vec<serde_json::Value> = d
            .txs
            .iter()
            .map(|t| {
                serde_json::json!({
                    "entry": t.entry_index,
                    "format": t.format.as_str(),
                    "signature": t.tx.signatures.first().map(|s| s.to_string()),
                })
            })
            .collect();
        v["entries"] = d.entries.into();
        v["txs"] = txs.into();
        v["skipped_txs"] = d.skipped.into();
        v["truncated"] = d.truncated.into();
    }
    v
}
