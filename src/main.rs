use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use clap::Parser;
use rand::{Rng, distributions::Alphanumeric, thread_rng};
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{self, Instant, MissedTickBehavior};
use std::sync::Arc;

#[derive(Parser, Debug, Clone)]
#[command(
    author,
    version,
    about = "Generate rate-limited TCP traffic for throughput testing"
)]
struct Args {
    #[arg(long, default_value = "127.0.0.1:9000")]
    bind: SocketAddr,

    #[arg(long, default_value_t = 1000)]
    messages_per_second: u32,

    #[arg(long, default_value_t = 100)]
    message_size: usize,

    #[arg(long, default_value_t = 10)]
    summary_interval: u64,
}

#[derive(Default)]
struct Stats {
    active_clients: AtomicUsize,
    total_messages: AtomicU64,
    total_bytes: AtomicU64,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    validate_args(&args)?;

    let stats = Arc::new(Stats::default());

    let listener = TcpListener::bind(args.bind).await?;
    let report_handle = tokio::spawn(report_stats(stats.clone(), args.summary_interval));

    println!(
        "listening on {} | per-client rate={} msg/s | message_size={} bytes | summary={}s",
        args.bind, args.messages_per_second, args.message_size, args.summary_interval
    );

    loop {
        tokio::select! {
            accept_result = listener.accept() => {
                let (stream, peer_addr) = accept_result?;
                let stats = stats.clone();
                let message_size = args.message_size;
                let messages_per_second = args.messages_per_second;

                stats.active_clients.fetch_add(1, Ordering::Relaxed);
                println!("client connected: {peer_addr} | active_clients={}", stats.active_clients.load(Ordering::Relaxed));

                tokio::spawn(async move {
                    if let Err(error) = serve_client(stream, message_size, stats.clone(), messages_per_second).await {
                        eprintln!("client disconnected: {peer_addr} | {error}");
                    } else {
                        println!("client disconnected: {peer_addr}");
                    }

                    stats.active_clients.fetch_sub(1, Ordering::Relaxed);
                });
            }
            ctrl_c = tokio::signal::ctrl_c() => {
                ctrl_c?;
                println!("shutdown requested");
                break;
            }
        }
    }

    report_handle.abort();
    Ok(())
}

fn build_payload(message_size: usize) -> Vec<u8> {
    let mut payload: Vec<u8> = thread_rng()
        .sample_iter(&Alphanumeric)
        .take(message_size.saturating_sub(1))
        .collect();
    payload.push(b'\n');
    payload
}

fn validate_args(args: &Args) -> Result<(), Box<dyn std::error::Error>> {
    if args.messages_per_second == 0 {
        return Err("--messages-per-second must be greater than 0".into());
    }

    if args.messages_per_second > 1_000_000_000 {
        return Err("--messages-per-second must be 1000000000 or less".into());
    }

    if args.message_size == 0 {
        return Err("--message-size must be greater than 0".into());
    }

    if args.summary_interval == 0 {
        return Err("--summary-interval must be greater than 0".into());
    }

    Ok(())
}

async fn serve_client(
    mut stream: TcpStream,
    message_size: usize,
    stats: Arc<Stats>,
    messages_per_second: u32,
) -> Result<(), std::io::Error> {
    let period = Duration::from_nanos(1_000_000_000 / u64::from(messages_per_second));
    let mut ticker = time::interval(period);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);

    loop {
        ticker.tick().await;
        let payload = build_payload(message_size);
        stream.write_all(payload.as_slice()).await?;

        stats.total_messages.fetch_add(1, Ordering::Relaxed);
        stats
            .total_bytes
            .fetch_add(payload.len() as u64, Ordering::Relaxed);
    }
}

async fn report_stats(stats: Arc<Stats>, summary_interval: u64) {
    let interval_duration = Duration::from_secs(summary_interval);
    let mut ticker = time::interval_at(Instant::now() + interval_duration, interval_duration);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);

    let mut last_messages = 0_u64;
    let mut last_bytes = 0_u64;

    loop {
        ticker.tick().await;

        let total_messages = stats.total_messages.load(Ordering::Relaxed);
        let total_bytes = stats.total_bytes.load(Ordering::Relaxed);
        let interval_messages = total_messages.saturating_sub(last_messages);
        let interval_bytes = total_bytes.saturating_sub(last_bytes);

        let msg_rate = interval_messages as f64 / summary_interval as f64;
        let byte_rate = interval_bytes as f64 / summary_interval as f64;

        println!(
            "{}s summary: clients={} messages={} bytes={} msg_rate={:.2}/s byte_rate={:.2}/s totals(messages={}, bytes={})",
            summary_interval,
            stats.active_clients.load(Ordering::Relaxed),
            interval_messages,
            interval_bytes,
            msg_rate,
            byte_rate,
            total_messages,
            total_bytes
        );

        last_messages = total_messages;
        last_bytes = total_bytes;
    }
}
