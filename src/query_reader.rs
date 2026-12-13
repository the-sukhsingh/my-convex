//! Bounded fixed-plan reads, separate from the mutation owner and schema reader.
use std::sync::atomic::Ordering;
#[cfg(test)]
use std::sync::mpsc;
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use duckdb::Connection;
use tokio::sync::oneshot;

use crate::read_control::{CancelOnDrop, ReadControl, ReadMonitor, StopReason, Watchdog};
use crate::read_metrics::ReadMetrics;
use crate::read_queue::FairQueue;
use crate::{
    AnalyticsError, CoordinatorError, QueryResult, Snapshot, Subscription, TenantContext,
    TimeseriesQuery,
};

type Reply<T> = oneshot::Sender<Result<T, CoordinatorError>>;

#[cfg(test)]
enum TestRead {
    Long(oneshot::Sender<String>),
    Resource { spilling: bool },
}

pub(crate) enum ReadCommand {
    Query {
        tenant: TenantContext,
        query: TimeseriesQuery,
        reply: Reply<QueryResult>,
    },
    Subscribe {
        tenant: TenantContext,
        query: TimeseriesQuery,
        reply: Reply<(Subscription, QueryResult)>,
    },
    Refresh {
        subscription: Subscription,
        reply: Reply<(Subscription, Option<QueryResult>)>,
    },
    #[cfg(test)]
    Barrier {
        tenant: TenantContext,
        entered: oneshot::Sender<String>,
        release: mpsc::Receiver<()>,
    },
}

#[derive(Clone)]
pub(crate) struct ReadHandle {
    queue: Arc<ReadQueue>,
    timeout: Duration,
    #[cfg(test)]
    slow_next: Arc<Mutex<Option<TestRead>>>,
}

struct ReadWork {
    command: ReadCommand,
    control: ReadControl,
    queued_at: Instant,
}

struct QueueState {
    pending: FairQueue<ReadWork>,
    closed: bool,
}

struct ReadQueue {
    state: Mutex<QueueState>,
    wake: Condvar,
    metrics: Arc<ReadMetrics>,
}

impl ReadCommand {
    fn tenant_id(&self) -> &str {
        match self {
            Self::Query { tenant, .. } | Self::Subscribe { tenant, .. } => tenant.id(),
            Self::Refresh { subscription, .. } => subscription.tenant_id(),
            #[cfg(test)]
            Self::Barrier { tenant, .. } => tenant.id(),
        }
    }

    fn is_closed(&self) -> bool {
        match self {
            Self::Query { reply, .. } => reply.is_closed(),
            Self::Subscribe { reply, .. } => reply.is_closed(),
            Self::Refresh { reply, .. } => reply.is_closed(),
            #[cfg(test)]
            Self::Barrier { entered, .. } => entered.is_closed(),
        }
    }

    fn reject(self, error: CoordinatorError) {
        match self {
            Self::Query { reply, .. } => {
                let _ = reply.send(Err(error));
            }
            Self::Subscribe { reply, .. } => {
                let _ = reply.send(Err(error));
            }
            Self::Refresh { reply, .. } => {
                let _ = reply.send(Err(error));
            }
            #[cfg(test)]
            Self::Barrier { .. } => {}
        }
    }
}

impl ReadQueue {
    fn reap(&self, state: &mut QueueState) {
        for work in state
            .pending
            .extract_if(|work| work.control.reason().is_some() || work.command.is_closed())
        {
            self.metrics.leave_queue(work.queued_at, true);
            if let Err(error) = stopped(&work.control) {
                work.command.reject(error);
            }
        }
    }

    fn admit(&self, work: ReadWork) -> Result<(), CoordinatorError> {
        let mut state = self.state.lock().unwrap();
        if state.closed {
            self.metrics.unavailable.fetch_add(1, Ordering::Relaxed);
            return Err(CoordinatorError::Unavailable);
        }
        // Bounded by the global queue capacity. Abandoned callers cannot hold
        // waiting capacity until a busy native worker next becomes available.
        self.reap(&mut state);
        let tenant = work.command.tenant_id().to_owned();
        if state.pending.push(tenant, work).is_err() {
            self.metrics.overloaded.fetch_add(1, Ordering::Relaxed);
            return Err(CoordinatorError::Busy);
        }
        self.metrics.admitted.fetch_add(1, Ordering::Relaxed);
        self.metrics.waiting.fetch_add(1, Ordering::Relaxed);
        self.wake.notify_one();
        Ok(())
    }

    fn recv(&self) -> Option<ReadWork> {
        let mut state = self.state.lock().unwrap();
        loop {
            self.reap(&mut state);
            if let Some(work) = state.pending.pop() {
                self.metrics.leave_queue(work.queued_at, false);
                return Some(work);
            }
            if state.closed {
                return None;
            }
            state = self.wake.wait(state).unwrap();
        }
    }

    fn close(&self) {
        let mut state = self.state.lock().unwrap();
        state.closed = true;
        for work in state.pending.extract_if(|_| true) {
            self.metrics.leave_queue(work.queued_at, true);
            let error = stopped(&work.control)
                .err()
                .unwrap_or(CoordinatorError::Unavailable);
            work.command.reject(error);
        }
        self.wake.notify_all();
    }
}

// Unlike a channel receiver, this queue has no implicit disconnection when a
// worker exits. Fail closed even on a worker panic so accepted callers cannot
// be left waiting in an orphaned queue.
struct ReaderExit {
    queue: Arc<ReadQueue>,
    monitor: ReadMonitor,
}

impl Drop for ReaderExit {
    fn drop(&mut self) {
        self.queue.close();
        self.monitor.stop();
    }
}

pub(crate) struct ReadPool {
    pub handle: ReadHandle,
    threads: Vec<JoinHandle<()>>,
    watchdog: Watchdog,
}

impl ReadPool {
    pub fn start(
        connections: Vec<Connection>,
        capacity: usize,
        timeout: Duration,
    ) -> std::io::Result<Self> {
        assert!(!connections.is_empty() && capacity > 0);
        let watchdog = Watchdog::start(connections.len())?;
        let queue = Arc::new(ReadQueue {
            state: Mutex::new(QueueState {
                pending: FairQueue::new(capacity),
                closed: false,
            }),
            wake: Condvar::new(),
            metrics: Arc::new(ReadMetrics::default()),
        });
        let mut pool = Self {
            handle: ReadHandle {
                queue,
                timeout,
                #[cfg(test)]
                slow_next: Arc::new(Mutex::new(None)),
            },
            threads: Vec::new(),
            watchdog,
        };
        for (index, connection) in connections.into_iter().enumerate() {
            let queue = pool.handle.queue.clone();
            let monitor = pool.watchdog.monitor.clone();
            #[cfg(test)]
            let slow_next = pool.handle.slow_next.clone();
            pool.threads.push(
                std::thread::Builder::new()
                    .name(format!("analytics-reader-{index}"))
                    .spawn(move || {
                        let _exit = ReaderExit {
                            queue: queue.clone(),
                            monitor: monitor.clone(),
                        };
                        while let Some(work) = queue.recv() {
                            execute(
                                &connection,
                                &monitor,
                                index,
                                work,
                                &queue.metrics,
                                #[cfg(test)]
                                &slow_next,
                            );
                        }
                    })?,
            );
        }
        Ok(pool)
    }

    pub fn close(&self) {
        self.handle.queue.close();
    }

    pub fn stop(&self) {
        self.close();
        self.watchdog.monitor.stop();
    }

    pub fn join(mut self) -> Result<(), CoordinatorError> {
        self.stop();
        let mut failed = false;
        for thread in self.threads.drain(..) {
            failed |= thread.join().is_err();
        }
        if failed {
            Err(CoordinatorError::Unavailable)
        } else {
            Ok(())
        }
    }
}

impl Drop for ReadPool {
    fn drop(&mut self) {
        // Also cleans up partially started pools and owner-startup failures.
        self.stop();
        for thread in self.threads.drain(..) {
            let _ = thread.join();
        }
    }
}

impl ReadHandle {
    pub fn telemetry(&self) -> serde_json::Value {
        self.queue.metrics.snapshot()
    }

    #[cfg(test)]
    pub fn submit(&self, command: ReadCommand) -> Result<(), CoordinatorError> {
        // Barriers establish fixture state; they are not analytical requests.
        // A short query budget must not expire setup under a loaded test runner.
        let timeout = match &command {
            ReadCommand::Barrier { .. } => Duration::from_secs(30),
            _ => self.timeout,
        };
        self.admit(ReadWork {
            command,
            control: ReadControl::new(timeout),
            queued_at: Instant::now(),
        })
    }

    #[cfg(test)]
    pub fn slow_next(&self, entered: oneshot::Sender<String>) {
        assert!(
            self.slow_next
                .lock()
                .unwrap()
                .replace(TestRead::Long(entered))
                .is_none()
        );
    }

    #[cfg(test)]
    pub fn resource_next(&self, spilling: bool) {
        assert!(
            self.slow_next
                .lock()
                .unwrap()
                .replace(TestRead::Resource { spilling })
                .is_none()
        );
    }

    fn admit(&self, work: ReadWork) -> Result<(), CoordinatorError> {
        self.queue.admit(work)
    }

    pub async fn query(
        &self,
        tenant: TenantContext,
        query: TimeseriesQuery,
    ) -> Result<QueryResult, CoordinatorError> {
        self.dispatch(|reply| ReadCommand::Query {
            tenant,
            query,
            reply,
        })
        .await
    }

    pub async fn subscribe(
        &self,
        tenant: TenantContext,
        query: TimeseriesQuery,
    ) -> Result<(Subscription, QueryResult), CoordinatorError> {
        self.dispatch(|reply| ReadCommand::Subscribe {
            tenant,
            query,
            reply,
        })
        .await
    }

    pub async fn refresh(
        &self,
        subscription: Subscription,
    ) -> Result<(Subscription, Option<QueryResult>), CoordinatorError> {
        self.dispatch(|reply| ReadCommand::Refresh {
            subscription,
            reply,
        })
        .await
    }

    async fn dispatch<T>(
        &self,
        build: impl FnOnce(Reply<T>) -> ReadCommand,
    ) -> Result<T, CoordinatorError> {
        let (reply, result) = oneshot::channel();
        let control = ReadControl::new(self.timeout);
        self.admit(ReadWork {
            command: build(reply),
            control: control.clone(),
            queued_at: Instant::now(),
        })?;
        let _cancel = CancelOnDrop(control);
        result.await.map_err(|_| CoordinatorError::Unavailable)?
    }
}

fn stopped(control: &ReadControl) -> Result<(), CoordinatorError> {
    match control.reason() {
        Some(StopReason::Cancelled) => Err(CoordinatorError::ReadCancelled),
        Some(StopReason::Deadline) => Err(CoordinatorError::ReadDeadlineExceeded),
        Some(StopReason::Shutdown) => Err(CoordinatorError::Unavailable),
        None => Ok(()),
    }
}

fn run_read<T>(
    anchor: &Connection,
    monitor: &ReadMonitor,
    worker: usize,
    control: &ReadControl,
    metrics: &Arc<ReadMetrics>,
    #[cfg(test)] slow_next: &Mutex<Option<TestRead>>,
    evaluate: impl FnOnce(&Snapshot) -> Result<T, AnalyticsError>,
) -> Result<T, CoordinatorError> {
    if monitor.is_stopping() {
        control.stop(StopReason::Shutdown);
    }
    stopped(control)?; // Expired queued work never opens a native snapshot.
    let connection = anchor.try_clone().map_err(AnalyticsError::from)?;
    // Interrupt the evaluation connection, not the anchor from which it was
    // cloned. Register before BEGIN/catalog reads, including their error paths.
    let registration = monitor.register(worker, control.clone(), connection.interrupt_handle());
    let result = Snapshot::open_cancellable(connection, registration, Some(metrics.clone()))
        .and_then(|snapshot| {
            #[cfg(test)]
            let hook = slow_next.lock().unwrap().take();
            #[cfg(test)]
            if let Some(hook) = hook {
                match hook {
                    TestRead::Long(entered) => {
                        let _ = entered.send(snapshot.commit_id());
                        snapshot.test_long_read()?;
                    }
                    TestRead::Resource { spilling } => {
                        snapshot.test_resource_read(spilling)?;
                    }
                }
            }
            // Recheck between native startup and the actual analytical plan.
            if control.reason().is_some() {
                return Ok(None);
            }
            evaluate(&snapshot).map(Some)
        });
    // The snapshot unregisters interruption before rollback/disconnect, avoiding
    // an interrupt racing native connection destruction. Cleanup completes on
    // every path before delivering a result or native deadline error.
    stopped(control)?;
    result?.ok_or(CoordinatorError::ReadCancelled)
}

fn execute(
    connection: &Connection,
    monitor: &ReadMonitor,
    worker: usize,
    work: ReadWork,
    metrics: &Arc<ReadMetrics>,
    #[cfg(test)] slow_next: &Mutex<Option<TestRead>>,
) {
    let ReadWork {
        command, control, ..
    } = work;
    match command {
        ReadCommand::Query {
            tenant,
            query,
            reply,
        } => {
            if !reply.is_closed() {
                let result = run_read(
                    connection,
                    monitor,
                    worker,
                    &control,
                    metrics,
                    #[cfg(test)]
                    slow_next,
                    |s| s.timeseries(&tenant, &query),
                );
                // The native snapshot is dropped before reply delivery. No
                // native transaction lives in the async/network executor.
                let _ = reply.send(result);
            }
        }
        ReadCommand::Subscribe {
            tenant,
            query,
            reply,
        } => {
            if !reply.is_closed() {
                let result = run_read(
                    connection,
                    monitor,
                    worker,
                    &control,
                    metrics,
                    #[cfg(test)]
                    slow_next,
                    |s| s.subscribe(&tenant, query),
                );
                let _ = reply.send(result);
            }
        }
        ReadCommand::Refresh {
            mut subscription,
            reply,
        } => {
            if !reply.is_closed() {
                let result = run_read(
                    connection,
                    monitor,
                    worker,
                    &control,
                    metrics,
                    #[cfg(test)]
                    slow_next,
                    |s| subscription.refresh_at(s),
                )
                .map(|result| (subscription, result));
                let _ = reply.send(result);
            }
        }
        #[cfg(test)]
        ReadCommand::Barrier {
            entered, release, ..
        } => {
            let snapshot = Snapshot::open(connection.try_clone().unwrap()).unwrap();
            let _ = entered.send(snapshot.commit_id());
            let _ = release.recv();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tenant(id: &str) -> TenantContext {
        TenantContext::new(id).unwrap()
    }

    fn query() -> TimeseriesQuery {
        TimeseriesQuery {
            from_ms: 0,
            to_ms: 60_000,
            event: None,
        }
    }

    fn barrier(handle: &ReadHandle, id: &str) -> (oneshot::Receiver<String>, mpsc::Sender<()>) {
        let (entered, ready) = oneshot::channel();
        let (release, wait) = mpsc::channel();
        handle
            .submit(ReadCommand::Barrier {
                tenant: tenant(id),
                entered,
                release: wait,
            })
            .unwrap();
        (ready, release)
    }

    #[tokio::test]
    async fn native_worker_takes_tenant_turns_and_busy_tenant_leaves_waiting_capacity() {
        let engine = crate::Engine::open(":memory:").unwrap();
        let pool = ReadPool::start(
            vec![engine.schema_reader_connection().unwrap()],
            6,
            Duration::from_secs(30),
        )
        .unwrap();
        let (ready, release) = barrier(&pool.handle, "hot");
        ready.await.unwrap(); // Hold a real native snapshot while filling the queue.
        let first = barrier(&pool.handle, "hot");
        let second = barrier(&pool.handle, "hot");
        let third = barrier(&pool.handle, "hot");
        let (reply, _result) = oneshot::channel();
        assert!(matches!(
            pool.handle.submit(ReadCommand::Query {
                tenant: tenant("hot"),
                query: query(),
                reply,
            }),
            Err(CoordinatorError::Busy)
        ));
        let cold = barrier(&pool.handle, "cold");
        let other = barrier(&pool.handle, "other");
        release.send(()).unwrap();
        // Each chosen job blocks the sole reader. Any wrong scheduling turn
        // prevents the expected job from starting and fails the fixture timeout.
        for (ready, release) in [first, cold, other, second, third] {
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(5), ready)
                    .await
                    .unwrap()
                    .unwrap(),
                "0"
            );
            release.send(()).unwrap();
        }
        pool.join().unwrap();
    }

    #[tokio::test]
    async fn abandoned_queue_entries_reclaim_tenant_and_global_slots_before_native_progress() {
        let mut engine = crate::Engine::open(":memory:").unwrap();
        for (id, amount) in [("a", 7), ("b", 13)] {
            engine
                .ingest(
                    &tenant(id),
                    "same-request",
                    &[crate::Event {
                        event_id: "same-event".into(),
                        subject_id: "subject".into(),
                        event: "visit".into(),
                        event_time_ms: 1,
                        amount_micros: Some(amount),
                        properties: Default::default(),
                    }],
                )
                .unwrap();
        }
        let pool = ReadPool::start(
            vec![engine.schema_reader_connection().unwrap()],
            2,
            Duration::from_secs(30),
        )
        .unwrap();
        let (ready, release) = barrier(&pool.handle, "held");
        ready.await.unwrap();
        let cancelled = ReadControl::new(Duration::from_secs(30));
        let expired = ReadControl::new(Duration::from_millis(1));
        let mut rejected = Vec::new();
        for (id, control) in [("a", cancelled.clone()), ("b", expired)] {
            let (reply, result) = oneshot::channel();
            pool.handle
                .admit(ReadWork {
                    queued_at: Instant::now(),
                    command: ReadCommand::Query {
                        tenant: tenant(id),
                        query: query(),
                        reply,
                    },
                    control,
                })
                .unwrap();
            rejected.push(result);
        }
        drop(CancelOnDrop(cancelled));
        tokio::time::sleep(Duration::from_millis(10)).await;
        let mut accepted = Vec::new();
        for id in ["a", "b"] {
            let (reply, result) = oneshot::channel();
            pool.handle
                .submit(ReadCommand::Query {
                    tenant: tenant(id),
                    query: query(),
                    reply,
                })
                .unwrap();
            accepted.push(result);
        }
        assert!(matches!(
            rejected.remove(0).await.unwrap(),
            Err(CoordinatorError::ReadCancelled)
        ));
        assert!(matches!(
            rejected.remove(0).await.unwrap(),
            Err(CoordinatorError::ReadDeadlineExceeded)
        ));
        // Still pinned: reclamation happened on admission, not worker progress.
        let metrics = pool.handle.telemetry();
        assert_eq!(metrics["discarded"], 2);
        assert_eq!(metrics["waiting"], 2);
        assert_eq!(metrics["snapshotLifetime"]["count"], 0); // Test barrier is excluded.
        let (reply, _result) = oneshot::channel();
        assert!(matches!(
            pool.handle.submit(ReadCommand::Query {
                tenant: tenant("new"),
                query: query(),
                reply,
            }),
            Err(CoordinatorError::Busy)
        ));
        release.send(()).unwrap();
        for (result, amount) in accepted.into_iter().zip(["7", "13"]) {
            let result = result.await.unwrap().unwrap();
            assert_eq!(result.rows[0].count, "1");
            assert_eq!(result.rows[0].total_amount_micros, amount);
        }
        let handle = pool.handle.clone();
        pool.join().unwrap();
        let metrics = handle.telemetry();
        assert_eq!(metrics["waiting"], 0);
        assert_eq!(metrics["activeSnapshots"], 0);
        assert_eq!(metrics["snapshotCleanup"]["count"], 2);
        assert_eq!(metrics["queueWait"]["count"], metrics["admitted"]);
        assert!(matches!(
            handle.query(tenant("a"), query()).await,
            Err(CoordinatorError::Unavailable)
        ));
    }

    #[test]
    fn query_setup_and_refresh_share_the_trusted_tenant_quota() {
        let engine = crate::Engine::open(":memory:").unwrap();
        let (a, _) = engine.subscribe(&tenant("a"), query()).unwrap();
        let (b, _) = engine.subscribe(&tenant("b"), query()).unwrap();
        let queue = ReadQueue {
            state: Mutex::new(QueueState {
                pending: FairQueue::new(4),
                closed: false,
            }),
            wake: Condvar::new(),
            metrics: Arc::new(ReadMetrics::default()),
        };
        let control = || ReadControl::new(Duration::from_secs(30));
        let (reply, _query) = oneshot::channel();
        queue
            .admit(ReadWork {
                queued_at: Instant::now(),
                control: control(),
                command: ReadCommand::Query {
                    tenant: tenant("a"),
                    query: query(),
                    reply,
                },
            })
            .unwrap();
        let (reply, _setup) = oneshot::channel();
        queue
            .admit(ReadWork {
                queued_at: Instant::now(),
                control: control(),
                command: ReadCommand::Subscribe {
                    tenant: tenant("a"),
                    query: query(),
                    reply,
                },
            })
            .unwrap();
        let (reply, _refresh) = oneshot::channel();
        assert!(matches!(
            queue.admit(ReadWork {
                queued_at: Instant::now(),
                control: control(),
                command: ReadCommand::Refresh {
                    subscription: a,
                    reply,
                }
            }),
            Err(CoordinatorError::Busy)
        ));
        let (reply, _refresh_b) = oneshot::channel();
        queue
            .admit(ReadWork {
                queued_at: Instant::now(),
                control: control(),
                command: ReadCommand::Refresh {
                    subscription: b,
                    reply,
                },
            })
            .unwrap();
        for expected in ["a", "b", "a"] {
            let work = queue.recv().unwrap();
            assert_eq!(work.command.tenant_id(), expected);
            work.command.reject(CoordinatorError::ReadCancelled);
        }
        queue.close();
        assert!(queue.recv().is_none());
    }

    #[tokio::test]
    async fn closed_reply_reclaims_quota_and_closing_wakes_all_idle_readers() {
        let queue = Arc::new(ReadQueue {
            state: Mutex::new(QueueState {
                pending: FairQueue::new(1),
                closed: false,
            }),
            wake: Condvar::new(),
            metrics: Arc::new(ReadMetrics::default()),
        });
        let (reply, result) = oneshot::channel();
        let control = ReadControl::new(Duration::from_secs(30));
        queue
            .admit(ReadWork {
                queued_at: Instant::now(),
                control: control.clone(),
                command: ReadCommand::Query {
                    tenant: tenant("a"),
                    query: query(),
                    reply,
                },
            })
            .unwrap();
        drop(result); // Even trusted/internal submissions without a cancel guard.
        let (reply, result) = oneshot::channel();
        queue
            .admit(ReadWork {
                queued_at: Instant::now(),
                control,
                command: ReadCommand::Query {
                    tenant: tenant("a"),
                    query: query(),
                    reply,
                },
            })
            .unwrap();
        queue.close();
        assert!(matches!(
            result.await.unwrap(),
            Err(CoordinatorError::Unavailable)
        ));
        let (done, received) = mpsc::channel();
        let mut threads = Vec::new();
        // Readers already asleep when close happens must also be woken.
        let idle = Arc::new(ReadQueue {
            state: Mutex::new(QueueState {
                pending: FairQueue::new(1),
                closed: false,
            }),
            wake: Condvar::new(),
            metrics: Arc::new(ReadMetrics::default()),
        });
        for _ in 0..2 {
            let idle = idle.clone();
            let done = done.clone();
            threads.push(std::thread::spawn(move || {
                assert!(idle.recv().is_none());
                done.send(()).unwrap();
            }));
        }
        idle.close();
        for _ in 0..2 {
            received.recv_timeout(Duration::from_secs(5)).unwrap();
        }
        for thread in threads {
            thread.join().unwrap();
        }
    }

    #[tokio::test]
    async fn worker_exit_guard_rejects_orphaned_work_and_stops_native_monitor() {
        let queue = Arc::new(ReadQueue {
            state: Mutex::new(QueueState {
                pending: FairQueue::new(1),
                closed: false,
            }),
            wake: Condvar::new(),
            metrics: Arc::new(ReadMetrics::default()),
        });
        let watchdog = Watchdog::start(1).unwrap();
        let (reply, result) = oneshot::channel();
        queue
            .admit(ReadWork {
                queued_at: Instant::now(),
                control: ReadControl::new(Duration::from_secs(30)),
                command: ReadCommand::Query {
                    tenant: tenant("a"),
                    query: query(),
                    reply,
                },
            })
            .unwrap();
        let exit = ReaderExit {
            queue: queue.clone(),
            monitor: watchdog.monitor.clone(),
        };
        assert!(
            std::thread::spawn(move || {
                let _exit = exit;
                panic!("injected reader failure");
            })
            .join()
            .is_err()
        );
        assert!(matches!(
            result.await.unwrap(),
            Err(CoordinatorError::Unavailable)
        ));
        assert!(watchdog.monitor.is_stopping());
        assert!(queue.recv().is_none());
        let (reply, _result) = oneshot::channel();
        assert!(matches!(
            queue.admit(ReadWork {
                queued_at: Instant::now(),
                control: ReadControl::new(Duration::from_secs(30)),
                command: ReadCommand::Query {
                    tenant: tenant("a"),
                    query: query(),
                    reply,
                }
            }),
            Err(CoordinatorError::Unavailable)
        ));
    }

    #[tokio::test]
    async fn expired_and_cancelled_queued_work_never_enters_a_snapshot() {
        let engine = crate::Engine::open(":memory:").unwrap();
        let pool = ReadPool::start(
            vec![engine.schema_reader_connection().unwrap()],
            4,
            Duration::from_secs(5),
        )
        .unwrap();
        let (entered, mut ready) = oneshot::channel();
        pool.handle.slow_next(entered);
        for expired in [false, true] {
            let control = ReadControl::new(if expired {
                Duration::ZERO
            } else {
                Duration::from_secs(5)
            });
            if !expired {
                control.stop(StopReason::Cancelled);
            }
            let (reply, result) = oneshot::channel();
            pool.handle
                .admit(ReadWork {
                    queued_at: Instant::now(),
                    control,
                    command: ReadCommand::Query {
                        tenant: TenantContext::new("one").unwrap(),
                        query: TimeseriesQuery {
                            from_ms: 0,
                            to_ms: 60_000,
                            event: None,
                        },
                        reply,
                    },
                })
                .unwrap();
            let error = result.await.unwrap();
            assert!(matches!(
                (expired, error),
                (false, Err(CoordinatorError::ReadCancelled))
                    | (true, Err(CoordinatorError::ReadDeadlineExceeded))
            ));
            assert!(matches!(
                ready.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ));
        }
        // The hook runs only after pinning a real snapshot. Neither rejected job
        // consumed it, so no native transaction was opened on either path.
        pool.handle.slow_next.lock().unwrap().take();
        assert!(
            pool.handle
                .query(
                    TenantContext::new("one").unwrap(),
                    TimeseriesQuery {
                        from_ms: 0,
                        to_ms: 60_000,
                        event: None
                    }
                )
                .await
                .unwrap()
                .rows
                .is_empty()
        );
        pool.join().unwrap();
    }
}
