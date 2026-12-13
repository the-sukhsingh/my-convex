//! Bounded fixed-plan reads, separate from the mutation owner and schema reader.
use std::sync::{Arc, Mutex, mpsc};
use std::thread::JoinHandle;

use duckdb::Connection;
use tokio::sync::oneshot;

use crate::{
    AnalyticsError, CoordinatorError, QueryResult, Snapshot, Subscription, TenantContext,
    TimeseriesQuery,
};

type Reply<T> = oneshot::Sender<Result<T, AnalyticsError>>;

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
    sender: Arc<Mutex<Option<mpsc::SyncSender<ReadCommand>>>>,
}

pub(crate) struct ReadPool {
    pub handle: ReadHandle,
    threads: Vec<JoinHandle<()>>,
}

impl ReadPool {
    pub fn start(connections: Vec<Connection>, capacity: usize) -> std::io::Result<Self> {
        assert!(!connections.is_empty() && capacity > 0);
        let (sender, receiver) = mpsc::sync_channel(capacity);
        let receiver = Arc::new(Mutex::new(receiver));
        let mut pool = Self {
            handle: ReadHandle {
                sender: Arc::new(Mutex::new(Some(sender))),
            },
            threads: Vec::new(),
        };
        for (index, connection) in connections.into_iter().enumerate() {
            let receiver = receiver.clone();
            pool.threads.push(
                std::thread::Builder::new()
                    .name(format!("analytics-reader-{index}"))
                    .spawn(move || {
                        loop {
                            // Hold this lock only while taking the next command.
                            // Native execution occurs concurrently on private connections.
                            let command = { receiver.lock().unwrap().recv() };
                            match command {
                                Ok(command) => execute(&connection, command),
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

    pub fn join(mut self) -> Result<(), CoordinatorError> {
        self.close();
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
        self.close();
        for thread in self.threads.drain(..) {
            let _ = thread.join();
        }
    }
}

impl ReadHandle {
    pub fn submit(&self, command: ReadCommand) -> Result<(), CoordinatorError> {
        let sender = self.sender.lock().unwrap();
        sender
            .as_ref()
            .ok_or(CoordinatorError::Unavailable)?
            .try_send(command)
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
        self.submit(build(reply))?;
        result
            .await
            .map_err(|_| CoordinatorError::Unavailable)?
            .map_err(CoordinatorError::Database)
    }
}

fn snapshot(connection: &Connection) -> Result<Snapshot, AnalyticsError> {
    Snapshot::open(connection.try_clone()?)
}

fn execute(connection: &Connection, command: ReadCommand) {
    match command {
        ReadCommand::Query {
            tenant,
            query,
            reply,
        } => {
            if !reply.is_closed() {
                let result = snapshot(connection).and_then(|s| s.timeseries(&tenant, &query));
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
                let result = snapshot(connection).and_then(|s| s.subscribe(&tenant, query));
                let _ = reply.send(result);
            }
        }
        ReadCommand::Refresh {
            mut subscription,
            reply,
        } => {
            if !reply.is_closed() {
                let result = snapshot(connection)
                    .and_then(|s| subscription.refresh_at(&s))
                    .map(|result| (subscription, result));
                let _ = reply.send(result);
            }
        }
        #[cfg(test)]
        ReadCommand::Barrier { entered, release } => {
            let snapshot = snapshot(connection).unwrap();
            let _ = entered.send(snapshot.commit_id());
            let _ = release.recv();
        }
    }
}
