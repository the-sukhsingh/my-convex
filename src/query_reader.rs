//! Bounded fixed-plan reads, separate from the mutation owner and schema reader.
use std::sync::{Arc, Mutex, mpsc};
use std::thread::JoinHandle;
use std::time::Duration;

use duckdb::Connection;
use tokio::sync::oneshot;

use crate::read_control::{CancelOnDrop, ReadControl, ReadMonitor, StopReason, Watchdog};
use crate::{
    AnalyticsError, CoordinatorError, QueryResult, Snapshot, Subscription, TenantContext,
    TimeseriesQuery,
};

type Reply<T> = oneshot::Sender<Result<T, CoordinatorError>>;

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
        entered: oneshot::Sender<String>,
        release: mpsc::Receiver<()>,
    },
}

#[derive(Clone)]
pub(crate) struct ReadHandle {
    // There is only one sending endpoint. Closing it under the admission lock
    // rejects new work and lets every worker drain already accepted commands.
    sender: Arc<Mutex<Option<mpsc::SyncSender<ReadWork>>>>,
    timeout: Duration,
    #[cfg(test)]
    slow_next: Arc<Mutex<Option<oneshot::Sender<String>>>>,
}

struct ReadWork {
    command: ReadCommand,
    control: ReadControl,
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
        let (sender, receiver) = mpsc::sync_channel(capacity);
        let receiver = Arc::new(Mutex::new(receiver));
        let mut pool = Self {
            handle: ReadHandle {
                sender: Arc::new(Mutex::new(Some(sender))),
                timeout,
                #[cfg(test)]
                slow_next: Arc::new(Mutex::new(None)),
            },
            threads: Vec::new(),
            watchdog,
        };
        for (index, connection) in connections.into_iter().enumerate() {
            let receiver = receiver.clone();
            let monitor = pool.watchdog.monitor.clone();
            #[cfg(test)]
            let slow_next = pool.handle.slow_next.clone();
            pool.threads.push(
                std::thread::Builder::new()
                    .name(format!("analytics-reader-{index}"))
                    .spawn(move || {
                        loop {
                            // Hold this lock only while taking the next command.
                            // Native execution occurs concurrently on private connections.
                            let command = { receiver.lock().unwrap().recv() };
                            match command {
                                Ok(work) => execute(
                                    &connection,
                                    &monitor,
                                    index,
                                    work,
                                    #[cfg(test)]
                                    &slow_next,
                                ),
                                Err(_) => break,
                            }
                        }
                    })?,
            );
        }
        Ok(pool)
    }

    pub fn close(&self) {
        self.handle.sender.lock().unwrap().take();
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
    #[cfg(test)]
    pub fn submit(&self, command: ReadCommand) -> Result<(), CoordinatorError> {
        self.admit(ReadWork {
            command,
            control: ReadControl::new(self.timeout),
        })
    }

    #[cfg(test)]
    pub fn slow_next(&self, entered: oneshot::Sender<String>) {
        assert!(self.slow_next.lock().unwrap().replace(entered).is_none());
    }

    fn admit(&self, work: ReadWork) -> Result<(), CoordinatorError> {
        let sender = self.sender.lock().unwrap();
        sender
            .as_ref()
            .ok_or(CoordinatorError::Unavailable)?
            .try_send(work)
            .map_err(|error| match error {
                mpsc::TrySendError::Full(_) => CoordinatorError::Busy,
                mpsc::TrySendError::Disconnected(_) => CoordinatorError::Unavailable,
            })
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
    #[cfg(test)] slow_next: &Mutex<Option<oneshot::Sender<String>>>,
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
    let result = Snapshot::open_cancellable(connection, registration).and_then(|snapshot| {
        #[cfg(test)]
        let hook = slow_next.lock().unwrap().take();
        #[cfg(test)]
        if let Some(entered) = hook {
            let _ = entered.send(snapshot.commit_id());
            snapshot.test_long_read()?;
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
    #[cfg(test)] slow_next: &Mutex<Option<oneshot::Sender<String>>>,
) {
    let ReadWork { command, control } = work;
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
                    #[cfg(test)]
                    slow_next,
                    |s| subscription.refresh_at(s),
                )
                .map(|result| (subscription, result));
                let _ = reply.send(result);
            }
        }
        #[cfg(test)]
        ReadCommand::Barrier { entered, release } => {
            let snapshot = Snapshot::open(connection.try_clone().unwrap()).unwrap();
            let _ = entered.send(snapshot.commit_id());
            let _ = release.recv();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
