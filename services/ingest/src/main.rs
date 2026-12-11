//! Reads commit events from Jetstream and prints a summary every few seconds.
//!
//! This is the first step of the ingest service: no Iggy yet, and no
//! reconnect. When the connection drops, the process exits.

mod engagement;
mod jetstream;
mod stats;

use std::io::{ErrorKind, Write};
use std::time::{Duration, Instant};

use anyhow::{Context, bail};
use clap::Parser;
use futures_util::StreamExt;
use jiff::Timestamp;
use tokio::time::MissedTickBehavior;
use tokio_tungstenite::tungstenite::Message;
use tracing::{debug, info, warn};
use url::Url;

use crate::jetstream::{Frame, Payload};
use crate::stats::Stats;

const SUMMARY_INTERVAL: Duration = Duration::from_secs(10);

#[derive(Parser)]
#[command(about = "Reads commit events from Jetstream and prints summaries")]
struct Args {
    /// Base URL of the Jetstream instance.
    #[arg(
        long,
        env = "JETSTREAM_URL",
        default_value = "wss://jetstream.us-east.bsky.network"
    )]
    jetstream_url: Url,

    /// Print every raw frame to stdout, one per line. Summaries still go to the log.
    #[arg(long)]
    jsonl: bool,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .with_writer(std::io::stderr)
        .init();

    let args = Args::parse();
    run(&args).await
}

async fn run(args: &Args) -> anyhow::Result<()> {
    let request = jetstream::subscribe_request(&args.jetstream_url)?;
    info!(url = %args.jetstream_url, "connecting to Jetstream");
    let (mut socket, _response) = tokio_tungstenite::connect_async(request)
        .await
        .context("failed to connect to Jetstream")?;
    info!("connected");

    let mut stats = Stats::default();
    let mut summary_timer = tokio::time::interval(SUMMARY_INTERVAL);
    // If the loop was blocked (e.g. by a slow stdout reader), don't fire the missed ticks in a burst.
    summary_timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
    summary_timer.tick().await; // The first tick completes immediately.
    let mut interval_start = Instant::now();

    loop {
        tokio::select! {
            _ = summary_timer.tick() => {
                // Rates use the real elapsed time: a tick can come late.
                let now = Instant::now();
                let summary = stats.take_summary(now - interval_start);
                interval_start = now;
                info!("{summary}");
            }
            message = socket.next() => {
                let Some(message) = message else {
                    bail!("Jetstream closed the connection");
                };
                match message.context("failed to read from Jetstream")? {
                    Message::Text(text) => {
                        // Take the arrival time before anything that can block, such as stdout.
                        let arrived = Timestamp::now();
                        if args.jsonl {
                            match writeln!(std::io::stdout(), "{}", text.as_str()) {
                                // The reader is done, e.g. `ingest --jsonl | head`.
                                Err(err) if err.kind() == ErrorKind::BrokenPipe => return Ok(()),
                                result => result.context("failed to write to stdout")?,
                            }
                        }
                        handle_frame(&mut stats, text.as_str(), arrived)?;
                    }
                    Message::Binary(_) => {
                        // We don't ask for compression, so we don't expect binary frames.
                        stats.record_unknown();
                        debug!("unexpected binary frame");
                    }
                    Message::Close(frame) => bail!("Jetstream closed the connection: {frame:?}"),
                    // Pings are answered by tungstenite itself.
                    Message::Ping(_) | Message::Pong(_) | Message::Frame(_) => {}
                }
            }
        }
    }
}

/// Parses one text frame and records it. Returns an error only for a terminal `error` frame.
fn handle_frame(stats: &mut Stats, text: &str, arrived: Timestamp) -> anyhow::Result<()> {
    match jetstream::parse_frame(text) {
        Ok(Frame::Message { payload }) => match payload {
            Payload::Commit(commit) => {
                if let Some((key, engagement)) = engagement::from_commit(&commit) {
                    debug!(key, post_uri = engagement.post_uri, event_time = %engagement.event_time,
                        kind = engagement.kind, "accepted engagement");
                }
                stats.record_commit(commit, arrived);
            }
            Payload::Info(info) => {
                // An advisory such as FutureCursor: a resume didn't go as asked.
                stats.record_info();
                warn!(%info, "Jetstream info frame");
            }
            Payload::Unknown => {
                stats.record_unknown();
                debug!(frame = text, "unknown payload type");
            }
        },
        Ok(Frame::Error { error, message }) => {
            bail!(
                "Jetstream sent an error: {error}: {}",
                message.unwrap_or_default()
            );
        }
        Err(err) => {
            stats.record_malformed();
            debug!(frame = text, "malformed frame: {err}");
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn malformed_frame_is_counted_and_processing_continues() {
        let mut stats = Stats::default();
        let arrived = Timestamp::now();
        let like_create = include_str!("../tests/fixtures/like-create.json");
        // A delete has no record and no cid.
        let post_delete = include_str!("../tests/fixtures/post-delete.json");
        handle_frame(&mut stats, like_create, arrived).unwrap();
        handle_frame(&mut stats, "{not json", arrived).unwrap();
        handle_frame(&mut stats, post_delete, arrived).unwrap();

        let summary = stats.take_summary(SUMMARY_INTERVAL);
        assert!(
            summary.contains("3 frames, 2 commits, 0 info, 1 malformed, 0 unknown"),
            "{summary}"
        );
        assert!(summary.contains("app.bsky.feed.post delete"), "{summary}");
        assert!(summary.contains("last seq 24664288900"), "{summary}");
    }

    #[test]
    fn error_frame_is_terminal() {
        let mut stats = Stats::default();
        let error = r#"{"$type": "error", "error": "ConsumerTooSlow", "message": "too slow"}"#;
        let err = handle_frame(&mut stats, error, Timestamp::now()).unwrap_err();
        assert!(err.to_string().contains("ConsumerTooSlow"), "{err}");
    }
}
