//! Fixed-cardinality foreground read diagnostics; never labelled by tenant.
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

const LIMITS_US: [u64; 6] = [100, 1_000, 10_000, 100_000, 1_000_000, 5_000_000];

#[derive(Default)]
struct Timing {
    count: AtomicU64,
    sum_us: AtomicU64,
    max_us: AtomicU64,
    buckets: [AtomicU64; 7],
}
impl Timing {
    fn record(&self, duration: Duration) {
        let us = duration.as_micros().min(u128::from(u64::MAX)) as u64;
        self.count.fetch_add(1, Ordering::Relaxed);
        self.sum_us.fetch_add(us, Ordering::Relaxed);
        self.max_us.fetch_max(us, Ordering::Relaxed);
        let bucket = LIMITS_US.iter().position(|limit| us <= *limit).unwrap_or(6);
        self.buckets[bucket].fetch_add(1, Ordering::Relaxed);
    }
    fn snapshot(&self) -> Value {
        json!({"count":self.count.load(Ordering::Relaxed),
            "sumUs":self.sum_us.load(Ordering::Relaxed), "maxUs":self.max_us.load(Ordering::Relaxed),
            "upperBoundsUs":[100,1000,10000,100000,1000000,5000000,null],
            "bucketCounts":self.buckets.each_ref().map(|n| n.load(Ordering::Relaxed))})
    }
}

#[derive(Default)]
pub(crate) struct ReadMetrics {
    pub admitted: AtomicU64,
    pub overloaded: AtomicU64,
    pub unavailable: AtomicU64,
    pub waiting: AtomicU64,
    pub dequeued: AtomicU64,
    pub discarded: AtomicU64,
    active_snapshots: AtomicU64,
    queue_wait: Timing,
    snapshot_lifetime: Timing,
    snapshot_cleanup: Timing,
}
impl ReadMetrics {
    pub fn leave_queue(&self, since: Instant, discarded: bool) {
        self.waiting.fetch_sub(1, Ordering::Relaxed);
        (if discarded {
            &self.discarded
        } else {
            &self.dequeued
        })
        .fetch_add(1, Ordering::Relaxed);
        self.queue_wait.record(since.elapsed());
    }
    pub fn snapshot(&self) -> Value {
        json!({"admitted":self.admitted.load(Ordering::Relaxed),
            "overloaded":self.overloaded.load(Ordering::Relaxed),
            "unavailable":self.unavailable.load(Ordering::Relaxed),
            "waiting":self.waiting.load(Ordering::Relaxed),
            "dequeued":self.dequeued.load(Ordering::Relaxed),
            "discarded":self.discarded.load(Ordering::Relaxed),
            "activeSnapshots":self.active_snapshots.load(Ordering::Relaxed),
            "queueWait":self.queue_wait.snapshot(),
            "snapshotLifetime":self.snapshot_lifetime.snapshot(),
            "snapshotCleanup":self.snapshot_cleanup.snapshot()})
    }
    pub fn start_snapshot(self: &Arc<Self>) -> SnapshotSpan {
        self.active_snapshots.fetch_add(1, Ordering::Relaxed);
        SnapshotSpan {
            metrics: self.clone(),
            started: Instant::now(),
            cleanup: None,
        }
    }
}

// Kept as the snapshot's final field: native connection destruction must finish
// before this guard publishes completion, including constructor-error paths.
pub(crate) struct SnapshotSpan {
    metrics: Arc<ReadMetrics>,
    started: Instant,
    cleanup: Option<Instant>,
}
impl SnapshotSpan {
    pub fn begin_cleanup(&mut self) {
        self.cleanup = Some(Instant::now());
    }
}
impl Drop for SnapshotSpan {
    fn drop(&mut self) {
        self.metrics
            .snapshot_lifetime
            .record(self.started.elapsed());
        if let Some(started) = self.cleanup {
            self.metrics.snapshot_cleanup.record(started.elapsed());
        }
        self.metrics
            .active_snapshots
            .fetch_sub(1, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn timing_buckets_are_disjoint_and_active_spans_end_on_drop() {
        let timing = Timing::default();
        for us in [0, 100, 101, 1000, 5_000_001] {
            timing.record(Duration::from_micros(us));
        }
        let sample = timing.snapshot();
        assert_eq!(sample["bucketCounts"], json!([2, 2, 0, 0, 0, 0, 1]));
        assert_eq!(sample["count"], 5);
        assert_eq!(sample["sumUs"], 5_001_202);
        assert_eq!(sample["maxUs"], 5_000_001);
        let metrics = Arc::new(ReadMetrics::default());
        let mut span = metrics.start_snapshot();
        assert_eq!(metrics.snapshot()["activeSnapshots"], 1);
        span.begin_cleanup();
        drop(span);
        assert_eq!(metrics.snapshot()["activeSnapshots"], 0);
        assert_eq!(metrics.snapshot()["snapshotCleanup"]["count"], 1);
    }
}
