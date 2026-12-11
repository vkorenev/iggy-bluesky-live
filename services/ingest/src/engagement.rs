//! Converts a Jetstream like into the partition key and engagement payload.

use std::sync::LazyLock;

use jiff::Timestamp;
use regex_lite::Regex;
use serde::Serialize;
use tracing::{debug, warn};

use crate::jetstream::{Commit, LIKE_COLLECTION};

static POST_URI: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^at://(did:[^:/]+:[^/]+)/app\.bsky\.feed\.post/[^/]+$").unwrap());

#[derive(Debug, Serialize)]
pub struct Engagement<'a> {
    pub kind: &'static str,
    pub post_uri: &'a str,
    pub event_time: Timestamp,
}

pub fn from_commit(commit: &Commit) -> Option<(&str, Engagement<'_>)> {
    if commit.collection != LIKE_COLLECTION || commit.operation != "create" {
        return None;
    }

    let Some(uri) = commit.record["subject"]["uri"].as_str() else {
        warn!(seq = commit.seq, "skipping like without a subject URI");
        return None;
    };
    let Some(captures) = POST_URI.captures(uri) else {
        debug!(
            seq = commit.seq,
            uri, "skipping subject outside the DID-based post URI pattern"
        );
        return None;
    };
    let (_, [author]) = captures.extract();

    Some((
        author,
        Engagement {
            kind: "like",
            post_uri: uri,
            event_time: commit.time,
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::jetstream::{Frame, Payload, parse_frame};
    use serde_json::json;

    fn like_create() -> Commit {
        let Frame::Message {
            payload: Payload::Commit(commit),
        } = parse_frame(include_str!("../tests/fixtures/like-create.json")).unwrap()
        else {
            panic!("expected a commit")
        };
        commit
    }

    #[test]
    fn keys_the_engagement_by_post_author_and_uses_jetstream_time() {
        let commit = like_create();
        let (key, engagement) = from_commit(&commit).unwrap();
        assert_eq!(key, "did:plc:gdcz3s2rofr4bbom5bx3kqrr");
        assert_eq!(
            serde_json::to_value(engagement).unwrap(),
            json!({
                "kind": "like",
                "post_uri": "at://did:plc:gdcz3s2rofr4bbom5bx3kqrr/app.bsky.feed.post/3mjfhkjsshs2q",
                "event_time": "2026-08-13T06:47:43.959305Z"
            })
        );
    }

    #[test]
    fn skips_other_commits() {
        let mut commit = like_create();
        commit.operation = "update".into();
        assert!(from_commit(&commit).is_none());
        commit.operation = "delete".into();
        commit.record = serde_json::Value::Null;
        assert!(from_commit(&commit).is_none());

        let mut commit = like_create();
        commit.collection = "app.bsky.feed.repost".into();
        assert!(from_commit(&commit).is_none());
    }

    #[test]
    fn skips_non_post_and_invalid_subjects() {
        let mut commit = like_create();
        for uri in [
            "at://did:web:alice.example/app.bsky.feed.generator/key",
            "https://alice.example/app.bsky.feed.post/key",
            "at://alice.example/app.bsky.feed.post/key",
            "at://did:plc:/app.bsky.feed.post/key",
            "at://did:web:alice.example/app.bsky.feed.post",
            "at://did:web:alice.example/app.bsky.feed.post/",
            "at://did:web:alice.example/app.bsky.feed.post/key/extra",
        ] {
            commit.record["subject"]["uri"] = json!(uri);
            assert!(from_commit(&commit).is_none(), "{uri}");
        }
        commit.record = json!({});
        assert!(from_commit(&commit).is_none());
    }
}
