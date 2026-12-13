//! Fixed-cardinality foreground read diagnostics; never labelled by tenant.
use crate::read_control::{ReadControl, StopReason};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc, Mutex,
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
        let us = duration_us(duration);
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
    // Only executing foreground snapshots enter this registry: its size is
    // bounded by the native reader count, never by tenants or queued requests.
    active_snapshots: Mutex<Vec<Arc<ActiveSnapshot>>>,
    queue_wait: Timing,
    snapshot_lifetime: Timing,
    snapshot_cleanup: Timing,
    cancelled_to_release: Timing,
    deadline_to_release: Timing,
    shutdown_to_release: Timing,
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
        let active = self.active_snapshots.lock().unwrap();
        let now = Instant::now();
        let oldest = active
            .iter()
            .map(|span| now.duration_since(span.started))
            .max();
        let (stopping_count, oldest_stopping) = active
            .iter()
            .filter_map(|span| span.control.as_ref()?.observed_stop())
            .fold((0, None), |(count, oldest), stop| {
                let age = now.saturating_duration_since(stop.observed_at);
                (
                    count + 1,
                    Some(oldest.map_or(age, |previous: Duration| previous.max(age))),
                )
            });
        let active_count = active.len();
        drop(active);
        json!({"admitted":self.admitted.load(Ordering::Relaxed),
            "overloaded":self.overloaded.load(Ordering::Relaxed),
            "unavailable":self.unavailable.load(Ordering::Relaxed),
            "waiting":self.waiting.load(Ordering::Relaxed),
            "dequeued":self.dequeued.load(Ordering::Relaxed),
            "discarded":self.discarded.load(Ordering::Relaxed),
            "activeSnapshots":active_count,
            "oldestSnapshotAgeUs":oldest.map(duration_us),
            "stoppingSnapshots":stopping_count,
            "oldestStoppingSnapshotAgeUs":oldest_stopping.map(duration_us),
            "queueWait":self.queue_wait.snapshot(),
            "snapshotLifetime":self.snapshot_lifetime.snapshot(),
            "snapshotCleanup":self.snapshot_cleanup.snapshot(),
            "stopToRelease":{
                "cancelled":self.cancelled_to_release.snapshot(),
                "deadline":self.deadline_to_release.snapshot(),
                "shutdown":self.shutdown_to_release.snapshot()}})
    }
    pub fn start_snapshot(self: &Arc<Self>, control: Option<ReadControl>) -> SnapshotSpan {
        let active = Arc::new(ActiveSnapshot {
            started: Instant::now(),
            control,
        });
        self.active_snapshots.lock().unwrap().push(active.clone());
        SnapshotSpan {
            metrics: self.clone(),
            active,
            cleanup: None,
        }
    }
}

fn duration_us(duration: Duration) -> u64 {
    duration.as_micros().min(u128::from(u64::MAX)) as u64
}

struct ActiveSnapshot {
    started: Instant,
    control: Option<ReadControl>,
}

// Kept as the snapshot's final field: native connection destruction must finish
// before this guard publishes completion, including constructor-error paths.
pub(crate) struct SnapshotSpan {
    metrics: Arc<ReadMetrics>,
    active: Arc<ActiveSnapshot>,
    cleanup: Option<Instant>,
}
impl SnapshotSpan {
    pub fn begin_cleanup(&mut self) {
        self.cleanup = Some(Instant::now());
    }
}
impl Drop for SnapshotSpan {
    fn drop(&mut self) {
        // This runs after native disconnect. Never poll reason() here: doing
        // so could invent a stop after evaluation/interrupt registration ended.
        let released_at = Instant::now();
        self.metrics
            .snapshot_lifetime
            .record(released_at.duration_since(self.active.started));
        if let Some(started) = self.cleanup {
            self.metrics
                .snapshot_cleanup
                .record(released_at.duration_since(started));
        }
        if let Some(stop) = self
            .active
            .control
            .as_ref()
            .and_then(ReadControl::observed_stop)
            .filter(|stop| stop.observed_at <= released_at)
        {
            let timing = match stop.reason {
                StopReason::Cancelled => &self.metrics.cancelled_to_release,
                StopReason::Deadline => &self.metrics.deadline_to_release,
                StopReason::Shutdown => &self.metrics.shutdown_to_release,
            };
            timing.record(released_at.duration_since(stop.observed_at));
        }
        self.metrics
            .active_snapshots
            .lock()
            .unwrap()
            .retain(|span| !Arc::ptr_eq(span, &self.active));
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
        let mut span = metrics.start_snapshot(None);
        assert_eq!(metrics.snapshot()["activeSnapshots"], 1);
        span.begin_cleanup();
        drop(span);
        assert_eq!(metrics.snapshot()["activeSnapshots"], 0);
        assert_eq!(metrics.snapshot()["snapshotCleanup"]["count"], 1);
    }

    #[test]
    fn live_ages_follow_the_oldest_remaining_snapshot_and_stop() {
        let metrics = Arc::new(ReadMetrics::default());
        let control = ReadControl::new(Duration::from_secs(30));
        let first = metrics.start_snapshot(Some(control.clone()));
        std::thread::sleep(Duration::from_millis(10));
        let second = metrics.start_snapshot(None);
        let sample = metrics.snapshot();
        assert_eq!(sample["activeSnapshots"], 2);
        assert!(sample["oldestSnapshotAgeUs"].as_u64().unwrap() >= 10_000);
        assert_eq!(sample["stoppingSnapshots"], 0);
        assert!(sample["oldestStoppingSnapshotAgeUs"].is_null());
        control.stop(StopReason::Cancelled);
        let sample = metrics.snapshot();
        assert_eq!(sample["stoppingSnapshots"], 1);
        assert!(
            sample["oldestStoppingSnapshotAgeUs"].as_u64().unwrap()
                <= duration_us(control.observed_stop().unwrap().observed_at.elapsed())
        );
        drop(first);
        let sample = metrics.snapshot();
        assert_eq!(sample["activeSnapshots"], 1);
        assert!(
            sample["oldestSnapshotAgeUs"].as_u64().unwrap()
                <= duration_us(second.active.started.elapsed())
        );
        assert_eq!(sample["stoppingSnapshots"], 0);
        assert!(sample["oldestStoppingSnapshotAgeUs"].is_null());
        drop(second);
        assert!(metrics.snapshot()["oldestSnapshotAgeUs"].is_null());
    }

    #[test]
    fn stop_to_release_keeps_the_first_cause_and_includes_cleanup() {
        let metrics = Arc::new(ReadMetrics::default());
        for reason in [
            StopReason::Cancelled,
            StopReason::Deadline,
            StopReason::Shutdown,
        ] {
            let control = ReadControl::new(Duration::from_secs(30));
            let mut span = metrics.start_snapshot(Some(control.clone()));
            span.begin_cleanup();
            control.stop(reason);
            let stop = control.observed_stop().unwrap();
            control.stop(StopReason::Cancelled);
            std::thread::sleep(Duration::from_millis(1));
            let before_drop = stop.observed_at.elapsed();
            drop(span);
            let sample = metrics.snapshot();
            let field = match reason {
                StopReason::Cancelled => "cancelled",
                StopReason::Deadline => "deadline",
                StopReason::Shutdown => "shutdown",
            };
            let timing = &sample["stopToRelease"][field];
            assert_eq!(timing["count"], 1);
            assert!(timing["maxUs"].as_u64().unwrap() >= duration_us(before_drop));
            assert!(timing["maxUs"].as_u64().unwrap() <= duration_us(stop.observed_at.elapsed()));
        }
        assert_eq!(metrics.snapshot()["activeSnapshots"], 0);
    }

    #[test]
    fn late_future_drop_and_unobserved_deadline_do_not_report_stopped_snapshots() {
        let metrics = Arc::new(ReadMetrics::default());
        let expired = ReadControl::new(Duration::ZERO);
        let span = metrics.start_snapshot(Some(expired.clone()));
        assert_eq!(metrics.snapshot()["stoppingSnapshots"], 0);
        drop(span);
        expired.stop(StopReason::Cancelled);
        let sample = metrics.snapshot();
        for cause in ["cancelled", "deadline", "shutdown"] {
            assert_eq!(sample["stopToRelease"][cause]["count"], 0);
        }
        assert!(sample["oldestSnapshotAgeUs"].is_null());
        assert!(sample["oldestStoppingSnapshotAgeUs"].is_null());
    }
}
