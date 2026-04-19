use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use clap::Parser;
use rand::{Rng, distributions::Alphanumeric, thread_rng};
use std::sync::Arc;
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{self, Instant, MissedTickBehavior};

#[derive(Parser, Debug, Clone)]
#[command(
    author,
    version,
    about = "Generate rate-limited TCP traffic for throughput testing"
)]
struct Args {
    #[arg(long, default_value = "127.0.0.1:9000")]
    bind: SocketAddr,

    #[arg(long, default_value = "1,000", value_parser = parse_u32_arg)]
    messages_per_second: u32,

    #[arg(long, default_value_t = 100, value_parser = parse_usize_arg)]
    message_size: usize,

    #[arg(long, default_value_t = 10, value_parser = parse_u64_arg)]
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
        args.bind,
        format_with_separators(args.messages_per_second),
        format_with_separators(args.message_size),
        format_with_separators(args.summary_interval)
    );

    loop {
        tokio::select! {
            accept_result = listener.accept() => {
                let (stream, peer_addr) = accept_result?;
                let stats = stats.clone();
                let message_size = args.message_size;
                let messages_per_second = args.messages_per_second;

                stats.active_clients.fetch_add(1, Ordering::Relaxed);
                println!(
                    "client connected: {peer_addr} | active_clients={}",
                    format_with_separators(stats.active_clients.load(Ordering::Relaxed))
                );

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

fn parse_u32_arg(value: &str) -> Result<u32, String> {
    value
        .replace(',', "")
        .parse()
        .map_err(|error| format!("invalid value '{value}': {error}"))
}

fn parse_usize_arg(value: &str) -> Result<usize, String> {
    value
        .replace(',', "")
        .parse()
        .map_err(|error| format!("invalid value '{value}': {error}"))
}

fn parse_u64_arg(value: &str) -> Result<u64, String> {
    value
        .replace(',', "")
        .parse()
        .map_err(|error| format!("invalid value '{value}': {error}"))
}

fn format_with_separators(value: impl ToString) -> String {
    let digits = value.to_string();
    let mut formatted = String::with_capacity(digits.len() + digits.len() / 3);

    for (index, ch) in digits.chars().rev().enumerate() {
        if index > 0 && index % 3 == 0 {
            formatted.push(',');
        }
        formatted.push(ch);
    }

    formatted.chars().rev().collect()
}

fn format_rate(value: f64) -> String {
    let rounded = format!("{value:.2}");
    let (whole, fractional) = rounded.split_once('.').unwrap_or((&rounded, "00"));
    format!("{}.{fractional}", format_with_separators(whole))
}

fn validate_args(args: &Args) -> Result<(), Box<dyn std::error::Error>> {
    if args.messages_per_second == 0 {
        return Err("--messages-per-second must be greater than 0".into());
    }

    if args.messages_per_second > 1_000_000_000 {
        return Err("--messages-per-second must be 1,000,000,000 or less".into());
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
    const BURST_INTERVAL_MS: u64 = 1;

    let payload = build_payload(message_size);
    let messages_per_burst = u64::from(messages_per_second) * BURST_INTERVAL_MS / 1_000;
    let remainder_per_burst = u64::from(messages_per_second) * BURST_INTERVAL_MS % 1_000;
    let burst_period = Duration::from_millis(BURST_INTERVAL_MS);
    let mut ticker = time::interval_at(Instant::now() + burst_period, burst_period);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut remainder_accumulator = 0_u64;
    let mut batch_buffer = Vec::with_capacity(payload.len() * messages_per_burst.max(1) as usize);

    loop {
        ticker.tick().await;

        let mut messages_to_send = messages_per_burst;
        remainder_accumulator += remainder_per_burst;
        if remainder_accumulator >= 1_000 {
            messages_to_send += 1;
            remainder_accumulator -= 1_000;
        }

        if messages_to_send == 0 {
            continue;
        }

        let required_capacity = payload.len() * messages_to_send as usize;
        if batch_buffer.capacity() < required_capacity {
            batch_buffer.reserve(required_capacity - batch_buffer.capacity());
        }

        batch_buffer.clear();
        for _ in 0..messages_to_send {
            batch_buffer.extend_from_slice(payload.as_slice());
        }

        stream.write_all(batch_buffer.as_slice()).await?;

        stats
            .total_messages
            .fetch_add(messages_to_send, Ordering::Relaxed);
        stats
            .total_bytes
            .fetch_add((payload.len() as u64) * messages_to_send, Ordering::Relaxed);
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
            "{}s summary: clients={} messages={} bytes={} msg_rate={}/s byte_rate={}/s totals(messages={}, bytes={})",
            format_with_separators(summary_interval),
            format_with_separators(stats.active_clients.load(Ordering::Relaxed)),
            format_with_separators(interval_messages),
            format_with_separators(interval_bytes),
            format_rate(msg_rate),
            format_rate(byte_rate),
            format_with_separators(total_messages),
            format_with_separators(total_bytes)
        );

        last_messages = total_messages;
        last_bytes = total_bytes;
    }
}

#[cfg(test)]
mod tests {
    use super::{format_rate, format_with_separators, parse_u32_arg};

    #[test]
    fn formats_integers_with_thousands_separators() {
        assert_eq!(format_with_separators(0), "0");
        assert_eq!(format_with_separators(999), "999");
        assert_eq!(format_with_separators(1_000), "1,000");
        assert_eq!(format_with_separators(1_234_567_890_u64), "1,234,567,890");
    }

    #[test]
    fn formats_rates_with_grouped_whole_portion() {
        assert_eq!(format_rate(12.0), "12.00");
        assert_eq!(format_rate(1_000.0), "1,000.00");
        assert_eq!(format_rate(12_345_678.9), "12,345,678.90");
    }

    #[test]
    fn parses_comma_grouped_integers() {
        assert_eq!(parse_u32_arg("1,000").unwrap(), 1_000);
    }
}
