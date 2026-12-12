use std::{
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread::JoinHandle,
};

use tokio::sync::{mpsc, oneshot, watch};

use crate::model::{encode_batch, validate_identifier};
use crate::{
    AnalyticsError, Engine, Event, IngestReceipt, QueryResult, SchemaDeployment, SchemaReceipt,
    SchemaStatus, Subscription, TenantContext, TimeseriesQuery,
};

#[derive(Debug, thiserror::Error)]
pub enum CoordinatorError {
    #[error("database queue is full")]
    Busy,
    #[error("database owner is unavailable or shutting down")]
    Unavailable,
    #[error(transparent)]
    Database(#[from] AnalyticsError),
    #[error(transparent)]
    Startup(#[from] std::io::Error),
}

type Reply<T> = oneshot::Sender<Result<T, AnalyticsError>>;

enum Command {
    DeploySchema {
        tenant: TenantContext,
        request: SchemaDeployment,
        reply: Reply<SchemaReceipt>,
    },
    SchemaStatus {
        tenant: TenantContext,
        reply: Reply<SchemaStatus>,
    },
    Ingest {
        tenant: TenantContext,
        id: String,
        events: Vec<Event>,
        reply: Reply<IngestReceipt>,
    },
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
    Shutdown(oneshot::Sender<()>),
    #[cfg(test)]
    Barrier {
        entered: oneshot::Sender<()>,
        release: std::sync::mpsc::Receiver<()>,
    },
}

#[derive(Clone)]
pub struct Coordinator {
    sender: mpsc::Sender<Command>,
    stopping: Arc<AtomicBool>,
    commits: watch::Receiver<String>,
}

/// Explicit shutdown drains accepted commands, closes DuckDB, then joins the
/// owner thread. Database work never runs on Tokio's network executor threads.
#[must_use = "call shutdown to drain accepted commands and join the database owner"]
pub struct DatabaseWorker {
    coordinator: Coordinator,
    thread: JoinHandle<()>,
}

impl Coordinator {
    pub fn start(
        path: impl AsRef<Path>,
        capacity: usize,
    ) -> Result<(Self, DatabaseWorker), CoordinatorError> {
        if !(1..=1024).contains(&capacity) {
            return Err(
                AnalyticsError::InvalidInput("queue capacity must be 1–1024".into()).into(),
            );
        }
        let engine = Engine::open(path)?;
        let head = engine.snapshot()?.commit_id();
        let (sender, receiver) = mpsc::channel(capacity);
        let (commits, observed) = watch::channel(head);
        let coordinator = Self {
            sender,
            stopping: Arc::new(AtomicBool::new(false)),
            commits: observed,
        };
        let thread = std::thread::Builder::new()
            .name("analytics-owner".into())
            .spawn(move || run_owner(engine, receiver, commits))?;
        let worker = DatabaseWorker {
            coordinator: coordinator.clone(),
            thread,
        };
        Ok((coordinator, worker))
    }

    pub fn notifications(&self) -> watch::Receiver<String> {
        let mut receiver = self.commits.clone();
        drop(receiver.borrow_and_update());
        receiver
    }

    pub fn is_stopping(&self) -> bool {
        self.stopping.load(Ordering::Acquire) || self.sender.is_closed()
    }

    pub async fn ingest(
        &self,
        tenant: TenantContext,
        id: String,
        events: Vec<Event>,
    ) -> Result<IngestReceipt, CoordinatorError> {
        validate_identifier("request ID", &id)?;
        encode_batch(&events)?;
        self.dispatch(|reply| Command::Ingest {
            tenant,
            id,
            events,
            reply,
        })
        .await
    }

    pub async fn query(
        &self,
        tenant: TenantContext,
        query: TimeseriesQuery,
    ) -> Result<QueryResult, CoordinatorError> {
        query.validate()?;
        self.dispatch(|reply| Command::Query {
            tenant,
            query,
            reply,
        })
        .await
    }

    pub async fn deploy_schema(
        &self,
        tenant: TenantContext,
        request: SchemaDeployment,
    ) -> Result<SchemaReceipt, CoordinatorError> {
        request.validate()?;
        self.dispatch(|reply| Command::DeploySchema {
            tenant,
            request,
            reply,
        })
        .await
    }

    pub async fn schema_status(
        &self,
        tenant: TenantContext,
    ) -> Result<SchemaStatus, CoordinatorError> {
        self.dispatch(|reply| Command::SchemaStatus { tenant, reply })
            .await
    }

    pub async fn subscribe(
        &self,
        tenant: TenantContext,
        query: TimeseriesQuery,
    ) -> Result<(Subscription, QueryResult), CoordinatorError> {
        query.validate()?;
        self.dispatch(|reply| Command::Subscribe {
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
        self.dispatch(|reply| Command::Refresh {
            subscription,
            reply,
        })
        .await
    }

    async fn dispatch<T: Send + 'static>(
        &self,
        build: impl FnOnce(Reply<T>) -> Command + Send,
    ) -> Result<T, CoordinatorError> {
        if self.is_stopping() {
            return Err(CoordinatorError::Unavailable);
        }
        let (reply, result) = oneshot::channel();
        self.sender
            .try_send(build(reply))
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => CoordinatorError::Busy,
                mpsc::error::TrySendError::Closed(_) => CoordinatorError::Unavailable,
            })?;
        result
            .await
            .map_err(|_| CoordinatorError::Unavailable)?
            .map_err(CoordinatorError::Database)
    }
}

impl DatabaseWorker {
    pub async fn shutdown(self) -> Result<(), CoordinatorError> {
        self.coordinator.stopping.store(true, Ordering::Release);
        let (finished, result) = oneshot::channel();
        let sent = self
            .coordinator
            .sender
            .send(Command::Shutdown(finished))
            .await
            .is_ok();
        let closed = sent && result.await.is_ok();
        let joined = tokio::task::spawn_blocking(move || self.thread.join()).await;
        if !closed || !matches!(joined, Ok(Ok(()))) {
            return Err(CoordinatorError::Unavailable);
        }
        Ok(())
    }
}

fn run_owner(
    mut engine: Engine,
    mut receiver: mpsc::Receiver<Command>,
    commits: watch::Sender<String>,
) {
    let mut finished = None;
    while let Some(command) = receiver.blocking_recv() {
        match command {
            Command::DeploySchema {
                tenant,
                request,
                reply,
            } => {
                if reply.is_closed() {
                    continue;
                }
                let result = engine.deploy_schema(&tenant, &request);
                if let Ok(receipt) = &result
                    && !receipt.replayed
                {
                    commits.send_replace(receipt.commit_id.clone());
                }
                let _ = reply.send(result);
            }
            Command::SchemaStatus { tenant, reply } => {
                if !reply.is_closed() {
                    let _ = reply.send(engine.schema_status(&tenant));
                }
            }
            Command::Ingest {
                tenant,
                id,
                events,
                reply,
            } => {
                if reply.is_closed() {
                    continue;
                }
                let result = engine.ingest(&tenant, &id, &events);
                if let Ok(receipt) = &result
                    && !receipt.replayed
                {
                    // Notify after durable commit, even if the HTTP request
                    // timed out during execution and no receiver remains.
                    commits.send_replace(receipt.commit_id.clone());
                }
                let _ = reply.send(result);
            }
            Command::Query {
                tenant,
                query,
                reply,
            } => {
                if !reply.is_closed() {
                    let _ = reply.send(
                        engine
                            .snapshot()
                            .and_then(|snapshot| snapshot.timeseries(&tenant, &query)),
                    );
                }
            }
            Command::Subscribe {
                tenant,
                query,
                reply,
            } => {
                if !reply.is_closed() {
                    let _ = reply.send(engine.subscribe(&tenant, query));
                }
            }
            Command::Refresh {
                mut subscription,
                reply,
            } => {
                if !reply.is_closed() {
                    let result = subscription
                        .refresh(&engine)
                        .map(|result| (subscription, result));
                    let _ = reply.send(result);
                }
            }
            Command::Shutdown(reply) => {
                // Close admission first, but process every already accepted
                // command before dropping the database and acknowledging.
                receiver.close();
                finished = Some(reply);
            }
            #[cfg(test)]
            Command::Barrier { entered, release } => {
                let _ = entered.send(());
                let _ = release.recv();
            }
        }
    }
    drop(engine);
    if let Some(finished) = finished {
        let _ = finished.send(());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tenant() -> TenantContext {
        TenantContext::new("one").unwrap()
    }
    fn query() -> TimeseriesQuery {
        TimeseriesQuery {
            from_ms: 0,
            to_ms: 60_000,
            event: None,
        }
    }
    fn event() -> Event {
        Event {
            event_id: "one".into(),
            subject_id: "user".into(),
            event: "visit".into(),
            event_time_ms: 0,
            amount_micros: None,
            properties: Default::default(),
        }
    }

    async fn block(owner: &Coordinator) -> std::sync::mpsc::Sender<()> {
        let (entered, ready) = oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        owner
            .sender
            .try_send(Command::Barrier {
                entered,
                release: wait,
            })
            .unwrap();
        ready.await.unwrap();
        release
    }

    #[tokio::test]
    async fn queue_rejects_overload_and_shutdown_drains_accepted_work() {
        let (owner, worker) = Coordinator::start(":memory:", 1).unwrap();
        let mut changes = owner.notifications();
        let release = block(&owner).await;
        let (reply, result) = oneshot::channel();
        owner
            .sender
            .try_send(Command::Ingest {
                tenant: tenant(),
                id: "accepted".into(),
                events: vec![event()],
                reply,
            })
            .unwrap();
        assert!(matches!(
            owner.query(tenant(), query()).await,
            Err(CoordinatorError::Busy)
        ));
        let shutdown = tokio::spawn(worker.shutdown());
        tokio::task::yield_now().await;
        release.send(()).unwrap();
        assert_eq!(result.await.unwrap().unwrap().inserted, 1);
        shutdown.await.unwrap().unwrap();
        changes.changed().await.unwrap();
        assert!(matches!(
            tokio::time::timeout(std::time::Duration::from_secs(1), changes.changed()).await,
            Ok(Err(_))
        ));
        assert!(matches!(
            owner.query(tenant(), query()).await,
            Err(CoordinatorError::Unavailable)
        ));
    }

    #[tokio::test]
    async fn cancelled_queued_writes_are_skipped_and_commits_wake_subscribers() {
        let (owner, worker) = Coordinator::start(":memory:", 2).unwrap();
        let mut changes = owner.notifications();
        let release = block(&owner).await;
        let (reply, result) = oneshot::channel();
        owner
            .sender
            .try_send(Command::Ingest {
                tenant: tenant(),
                id: "cancelled".into(),
                events: vec![event()],
                reply,
            })
            .unwrap();
        drop(result);
        release.send(()).unwrap();
        assert!(
            owner
                .query(tenant(), query())
                .await
                .unwrap()
                .rows
                .is_empty()
        );
        assert!(!changes.has_changed().unwrap());
        let receipt = owner
            .ingest(tenant(), "committed".into(), vec![event()])
            .await
            .unwrap();
        changes.changed().await.unwrap();
        assert_eq!(*changes.borrow_and_update(), receipt.commit_id);
        owner
            .ingest(tenant(), "committed".into(), vec![event()])
            .await
            .unwrap();
        assert!(!changes.has_changed().unwrap());
        worker.shutdown().await.unwrap();
    }
}
