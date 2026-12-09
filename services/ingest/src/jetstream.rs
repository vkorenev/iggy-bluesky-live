//! The parts of the Jetstream v2 protocol that `ingest` uses.
//!
//! Wire format: <https://bsky.network/docs/jetstream/>. Every WebSocket text
//! frame is a JSON envelope: `{"$type": "message", "payload": {...}}` for
//! events and advisories, or `{"$type": "error", ...}` for a terminal error.

use anyhow::Context;
use jiff::Timestamp;
use serde::Deserialize;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::handshake::client::Request;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use url::Url;

const SUBSCRIBE_PATH: &str = "/xrpc/network.bsky.jetstream.subscribeEvents";

/// The WebSocket subprotocol Jetstream v2 offers. Optional, but it pins the framing.
const SUBPROTOCOL: &str = "xrpc.v1.json";

/// The collections we subscribe to: posts, likes and reposts.
const COLLECTIONS: [&str; 3] = [
    "app.bsky.feed.post",
    "app.bsky.feed.like",
    "app.bsky.feed.repost",
];

/// Builds the WebSocket handshake request: commits only, from [`COLLECTIONS`],
/// offering the `xrpc.v1.json` subprotocol.
///
/// Jetstream takes one `collections` parameter per collection, not a
/// comma-separated list.
pub fn subscribe_request(base: &Url) -> anyhow::Result<Request> {
    let mut url = base.clone();
    url.set_path(SUBSCRIBE_PATH);
    {
        let mut query = url.query_pairs_mut();
        query.clear();
        query.append_pair("kinds", "commit");
        for collection in COLLECTIONS {
            query.append_pair("collections", collection);
        }
    }

    let mut request = url
        .as_str()
        .into_client_request()
        .with_context(|| format!("invalid Jetstream URL: {url}"))?;
    request.headers_mut().insert(
        "Sec-WebSocket-Protocol",
        HeaderValue::from_static(SUBPROTOCOL),
    );
    Ok(request)
}

/// One WebSocket text frame.
#[derive(Debug, Deserialize)]
#[serde(tag = "$type")]
pub enum Frame {
    #[serde(rename = "message")]
    Message { payload: Payload },
    /// Terminal: the server closes the connection after it, e.g. `ConsumerTooSlow`.
    #[serde(rename = "error")]
    Error {
        error: String,
        message: Option<String>,
    },
}

/// The event or advisory inside a `message` frame.
#[derive(Debug, Deserialize)]
#[serde(tag = "$type")]
pub enum Payload {
    #[serde(rename = "network.bsky.jetstream.subscribeEvents#commit")]
    Commit(Commit),
    /// A seq-less advisory, such as `FutureCursor` or `OutdatedCursor`.
    /// Its fields aren't documented, so we keep them as raw JSON.
    #[serde(rename = "network.bsky.jetstream.subscribeEvents#info")]
    Info(serde_json::Value),
    /// Identity, account and sync events, which `kinds=commit` should filter out,
    /// and any payload type added later.
    #[serde(other)]
    Unknown,
}

/// A commit event: a record was created, updated or deleted.
///
/// Only the fields `ingest` uses so far; the rest are ignored.
#[derive(Debug, Deserialize)]
pub struct Commit {
    /// The resume position. Unique and increasing, but only on the instance that assigned it.
    pub seq: u64,
    /// Event time: when Jetstream saw the commit.
    pub time: Timestamp,
    /// `create`, `update` or `delete`. A plain string while it's only a label in the summary.
    pub operation: String,
    pub collection: String,
}

pub fn parse_frame(text: &str) -> serde_json::Result<Frame> {
    serde_json::from_str(text)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_create() {
        let text = include_str!("../tests/fixtures/like-create.json");
        let Frame::Message {
            payload: Payload::Commit(commit),
        } = parse_frame(text).unwrap()
        else {
            panic!("expected a commit");
        };
        assert_eq!(commit.seq, 24664288881);
        assert_eq!(commit.operation, "create");
        assert_eq!(commit.collection, "app.bsky.feed.like");
        assert_eq!(commit.time.to_string(), "2026-08-13T06:47:43.959305Z");
    }

    #[test]
    fn parses_info() {
        let text = r#"{"$type": "message", "payload": {
            "$type": "network.bsky.jetstream.subscribeEvents#info",
            "name": "FutureCursor", "message": "cursor is in the future"}}"#;
        let Frame::Message {
            payload: Payload::Info(info),
        } = parse_frame(text).unwrap()
        else {
            panic!("expected an info frame");
        };
        assert_eq!(info["name"], "FutureCursor");
    }

    #[test]
    fn unknown_payload_type_is_not_an_error() {
        let text = r#"{"$type": "message", "payload": {
            "$type": "network.bsky.jetstream.subscribeEvents#identity", "did": "did:plc:x"}}"#;
        assert!(matches!(
            parse_frame(text).unwrap(),
            Frame::Message {
                payload: Payload::Unknown
            }
        ));
    }

    #[test]
    fn subscribe_request() {
        let base = Url::parse("wss://jetstream.example.com").unwrap();
        let request = super::subscribe_request(&base).unwrap();
        assert_eq!(
            request.uri(),
            "wss://jetstream.example.com/xrpc/network.bsky.jetstream.subscribeEvents\
             ?kinds=commit&collections=app.bsky.feed.post\
             &collections=app.bsky.feed.like&collections=app.bsky.feed.repost"
        );
        assert_eq!(request.headers()["Sec-WebSocket-Protocol"], "xrpc.v1.json");
    }
}
