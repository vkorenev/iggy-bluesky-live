//! Counters for the periodic summary.

use std::collections::BTreeMap;
use std::time::Duration;

use jiff::Timestamp;

use crate::jetstream::Commit;

/// Counters since the last summary.
#[derive(Debug, Default)]
pub struct Stats {
    info: u64,
    malformed: u64,
    unknown: u64,
    /// Commits per (collection, operation).
    commits: BTreeMap<(String, String), u64>,
    /// Lateness is arrival time minus event time. It can be negative if clocks disagree.
    lateness_sum_ms: i128,
    lateness_max_ms: Option<i128>,
    last_seq: Option<u64>,
}

impl Stats {
    pub fn record_commit(&mut self, commit: Commit, arrived: Timestamp) {
        let key = (commit.collection, commit.operation);
        *self.commits.entry(key).or_default() += 1;

        let lateness_ms = (arrived - commit.time).as_millis();
        self.lateness_sum_ms += lateness_ms;
        self.lateness_max_ms = Some(
            self.lateness_max_ms
                .map_or(lateness_ms, |max| max.max(lateness_ms)),
        );
        self.last_seq = Some(commit.seq);
    }

    pub fn record_info(&mut self) {
        self.info += 1;
    }

    pub fn record_malformed(&mut self) {
        self.malformed += 1;
    }

    pub fn record_unknown(&mut self) {
        self.unknown += 1;
    }

    /// Formats the summary for an interval of the given length and starts a new one.
    /// The last seq carries over.
    pub fn take_summary(&mut self, interval: Duration) -> String {
        let commits: u64 = self.commits.values().sum();
        let frames = commits + self.info + self.malformed + self.unknown;
        let mut parts = vec![format!(
            "{frames} frames, {commits} commits, {} info, {} malformed, {} unknown",
            self.info, self.malformed, self.unknown,
        )];
        for ((collection, operation), count) in &self.commits {
            let rate = *count as f64 / interval.as_secs_f64();
            parts.push(format!("{collection} {operation} {rate:.1}/s"));
        }
        if let Some(max) = self.lateness_max_ms {
            let mean = self.lateness_sum_ms / i128::from(commits);
            parts.push(format!("lateness mean {mean} ms, max {max} ms"));
        }
        if let Some(seq) = self.last_seq {
            parts.push(format!("last seq {seq}"));
        }

        *self = Stats {
            last_seq: self.last_seq,
            ..Stats::default()
        };
        parts.join("; ")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn summarizes_each_interval_and_keeps_last_seq() {
        let mut stats = Stats::default();
        let interval = Duration::from_secs(10);
        let arrived = Timestamp::UNIX_EPOCH;
        for (seq, operation, time_ms) in [(1, "create", 30), (2, "create", 10), (3, "delete", 20)] {
            let commit = Commit {
                seq,
                time: Timestamp::from_millisecond(time_ms).unwrap(),
                operation: operation.into(),
                collection: "app.bsky.feed.like".into(),
            };
            stats.record_commit(commit, arrived);
        }
        stats.record_info();
        stats.record_malformed();
        stats.record_unknown();

        let summary = stats.take_summary(interval);
        assert!(summary.contains("6 frames"), "{summary}");
        assert!(
            summary.contains("app.bsky.feed.like create 0.2/s"),
            "{summary}"
        );
        assert!(
            summary.contains("app.bsky.feed.like delete 0.1/s"),
            "{summary}"
        );
        assert!(
            summary.contains("lateness mean -20 ms, max -10 ms"),
            "{summary}"
        );

        let next = stats.take_summary(interval);
        assert!(next.contains("0 frames"), "{next}");
        assert!(next.contains("last seq 3"), "{next}");
    }
}
