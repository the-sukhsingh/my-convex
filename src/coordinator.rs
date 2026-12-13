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
use crate::query_reader::{ReadHandle, ReadPool};
use crate::{
    AnalyticsError, Engine, Event, IngestReceipt, QueryResult, SchemaDeployment, SchemaReceipt,
    SchemaStatus, Subscription, TenantContext, TimeseriesQuery,
};
use crate::{
    SchemaStage,
    schema_reader::{ReaderCommand, SchemaReader},
};

#[derive(Debug, thiserror::Error)]
pub enum CoordinatorError {
    #[error("analytical read deadline exceeded")]
    ReadDeadlineExceeded,
    #[error("analytical read cancelled")]
    ReadCancelled,
    #[error("database admission capacity exhausted")]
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
    StageSchema {
        tenant: TenantContext,
        request: SchemaDeployment,
        reply: Reply<SchemaStage>,
    },
    SchemaStage {
        tenant: TenantContext,
        id: String,
        cancel: bool,
        reply: Reply<SchemaStage>,
    },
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
    Shutdown(oneshot::Sender<()>),
    #[cfg(test)]
    Barrier {
        entered: oneshot::Sender<()>,
        release: std::sync::mpsc::Receiver<()>,
    },
    #[cfg(test)]
    ReaderBarrier {
        entered: oneshot::Sender<()>,
        release: std::sync::mpsc::Receiver<()>,
    },
    #[cfg(test)]
    SlowSchemaReader(oneshot::Sender<()>),
}

#[derive(Clone)]
pub struct Coordinator {
    sender: mpsc::Sender<Command>,
    reads: ReadHandle,
    stopping: Arc<AtomicBool>,
    commits: watch::Receiver<String>,
}

/// Explicit shutdown drains accepted commands and joins the owner and readers,
/// releasing every native connection. Database work never runs on Tokio's network threads.
#[must_use = "call shutdown to drain accepted commands and join the database owner"]
pub struct DatabaseWorker {
    coordinator: Coordinator,
    thread: JoinHandle<()>,
    reads: ReadPool,
}

impl Coordinator {
    pub(crate) fn read_telemetry(&self) -> serde_json::Value {
        self.reads.telemetry()
    }

    pub fn start(
        path: impl AsRef<Path>,
        capacity: usize,
    ) -> Result<(Self, DatabaseWorker), CoordinatorError> {
        Self::start_with_read_timeout(path, capacity, std::time::Duration::from_secs(5))
    }

    /// End-to-end analytical budget, including queue wait and native snapshot
    /// evaluation. Native interruption/cleanup is cooperative, not a hard kill.
    pub fn start_with_read_timeout(
        path: impl AsRef<Path>,
        capacity: usize,
        read_timeout: std::time::Duration,
    ) -> Result<(Self, DatabaseWorker), CoordinatorError> {
        Self::start_with_limits(path, capacity, read_timeout, crate::NativeLimits::default())
    }

    /// Configure shared native budgets before the writer or any reader starts.
    pub fn start_with_limits(
        path: impl AsRef<Path>,
        capacity: usize,
        read_timeout: std::time::Duration,
        limits: crate::NativeLimits,
    ) -> Result<(Self, DatabaseWorker), CoordinatorError> {
        if read_timeout < std::time::Duration::from_millis(1)
            || read_timeout > std::time::Duration::from_secs(300)
        {
            return Err(AnalyticsError::InvalidInput(
                "read timeout must be 1–300000 milliseconds".into(),
            )
            .into());
        }
        if !(1..=1024).contains(&capacity) {
            return Err(
                AnalyticsError::InvalidInput("queue capacity must be 1–1024".into()).into(),
            );
        }
        let engine = Engine::open_with_limits(path, &limits)?;
        let reader = SchemaReader::start(engine.schema_reader_connection()?)?;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let head = engine.snapshot()?.commit_id();
        let reads = ReadPool::start(
            vec![
                engine.schema_reader_connection()?,
                engine.schema_reader_connection()?,
            ],
            capacity,
            read_timeout,
        )?;
        let (sender, receiver) = mpsc::channel(capacity);
        let (commits, observed) = watch::channel(head);
        let coordinator = Self {
            sender,
            reads: reads.handle.clone(),
            stopping: Arc::new(AtomicBool::new(false)),
            commits: observed,
        };
        let thread = std::thread::Builder::new()
            .name("analytics-owner".into())
            .spawn(move || runtime.block_on(run_owner(engine, receiver, commits, reader)))?;
        let worker = DatabaseWorker {
            coordinator: coordinator.clone(),
            thread,
            reads,
        };
        Ok((coordinator, worker))
    }

    pub fn notifications(&self) -> watch::Receiver<String> {
        let mut receiver = self.commits.clone();
        drop(receiver.borrow_and_update());
        receiver
    }

    #[cfg(test)]
    pub(crate) fn slow_next_read(&self) -> oneshot::Receiver<String> {
        let (entered, ready) = oneshot::channel();
        self.reads.slow_next(entered);
        ready
    }

    #[cfg(test)]
    pub(crate) async fn hold_test_read(&self) -> std::sync::mpsc::Sender<()> {
        let (entered, ready) = oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        self.reads
            .submit(crate::query_reader::ReadCommand::Barrier {
                tenant: TenantContext::new("held-test-reader").unwrap(),
                entered,
                release: wait,
            })
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), ready)
            .await
            .unwrap()
            .unwrap();
        release
    }

    #[cfg(test)]
    pub(crate) fn enqueue_test_read(
        &self,
        tenant: TenantContext,
    ) -> oneshot::Receiver<Result<QueryResult, CoordinatorError>> {
        let (reply, result) = oneshot::channel();
        self.reads
            .submit(crate::query_reader::ReadCommand::Query {
                tenant,
                query: TimeseriesQuery {
                    from_ms: 0,
                    to_ms: 60_000,
                    event: None,
                },
                reply,
            })
            .unwrap();
        result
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
        if self.is_stopping() {
            return Err(CoordinatorError::Unavailable);
        }
        self.reads.query(tenant, query).await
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

    pub async fn stage_schema(
        &self,
        tenant: TenantContext,
        request: SchemaDeployment,
    ) -> Result<SchemaStage, CoordinatorError> {
        request.validate()?;
        self.dispatch(|reply| Command::StageSchema {
            tenant,
            request,
            reply,
        })
        .await
    }
    pub async fn schema_stage(
        &self,
        tenant: TenantContext,
        id: String,
        cancel: bool,
    ) -> Result<SchemaStage, CoordinatorError> {
        validate_identifier("staged deployment request ID", &id)?;
        self.dispatch(|reply| Command::SchemaStage {
            tenant,
            id,
            cancel,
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
        if self.is_stopping() {
            return Err(CoordinatorError::Unavailable);
        }
        self.reads.subscribe(tenant, query).await
    }

    pub async fn refresh(
        &self,
        subscription: Subscription,
    ) -> Result<(Subscription, Option<QueryResult>), CoordinatorError> {
        if self.is_stopping() {
            return Err(CoordinatorError::Unavailable);
        }
        self.reads.refresh(subscription).await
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
        self.reads.stop();
        let (finished, result) = oneshot::channel();
        let sent = self
            .coordinator
            .sender
            .send(Command::Shutdown(finished))
            .await
            .is_ok();
        let closed = sent && result.await.is_ok();
        let joined = tokio::task::spawn_blocking(move || {
            // Join both owners even if either failed, so shutdown releases every
            // native connection before reporting completion or failure.
            let owner = self.thread.join();
            let reads = self.reads.join();
            owner.is_ok() && reads.is_ok()
        })
        .await;
        if !closed || !matches!(joined, Ok(true)) {
            return Err(CoordinatorError::Unavailable);
        }
        Ok(())
    }
}

async fn run_owner(
    mut engine: Engine,
    mut receiver: mpsc::Receiver<Command>,
    commits: watch::Sender<String>,
    mut reader: SchemaReader,
) {
    let mut finished = None;
    let (mut busy, mut pending, mut reader_live) = (false, true, true);
    let mut cancelling = false;
    let mut after = (String::new(), String::new());
    let mut retry_at = std::time::Instant::now();
    let mut interrupt_tick = tokio::time::interval(std::time::Duration::from_millis(10));
    interrupt_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        if !busy
            && pending
            && reader_live
            && finished.is_none()
            && std::time::Instant::now() >= retry_at
        {
            match engine.next_schema_work(&after) {
                Ok(Some(work)) => {
                    after = (work.tenant.clone(), work.id.clone());
                    if reader.submit(ReaderCommand::Page(work)).is_ok() {
                        busy = true;
                    } else {
                        retry_at = std::time::Instant::now() + std::time::Duration::from_secs(1);
                    }
                }
                Ok(None) => pending = false,
                Err(_) => {
                    retry_at = std::time::Instant::now() + std::time::Duration::from_secs(1);
                }
            }
        }
        // Unbiased selection lets both accepted foreground work and completed
        // pages progress under load. There is at most one native page in flight.
        let command = tokio::select! {
            command = receiver.recv() => match command { Some(command) => command, None => break },
            page = reader.results.recv(), if reader_live && finished.is_none() => {
                busy = false;
                cancelling = false;
                pending = true;
                match page {
                    Some(page) => match engine.apply_schema_page(&page) {
                        Ok(Some(commit)) => { commits.send_replace(commit); },
                        Ok(None) => {},
                        Err(_) => { retry_at = std::time::Instant::now() + std::time::Duration::from_secs(1); }
                    },
                    None => { reader_live = false; let _ = engine.fail_schema_reader(); }
                }
                continue;
            },
            _ = tokio::time::sleep(std::time::Duration::from_secs(1)), if pending && !busy && reader_live && finished.is_none() => continue,
            _ = interrupt_tick.tick(), if busy && cancelling && finished.is_none() => {
                reader.retry_cancellation();
                continue;
            },
        };
        match command {
            Command::StageSchema {
                tenant,
                request,
                reply,
            } => {
                if reply.is_closed() {
                    continue;
                }
                let result = if reader_live {
                    engine.stage_schema(&tenant, &request)
                } else {
                    Err(AnalyticsError::SchemaStageCapacity)
                };
                pending = true;
                let _ = reply.send(result);
            }
            Command::SchemaStage {
                tenant,
                id,
                cancel,
                reply,
            } => {
                if !reply.is_closed() {
                    let result = if cancel {
                        engine.cancel_schema_stage(&tenant, &id)
                    } else {
                        engine.schema_stage(&tenant, &id)
                    };
                    if cancel
                        && let Ok(job) = &result
                        && job.state == crate::StageState::Cancelled
                    {
                        cancelling |= reader.cancel(tenant.id(), &id);
                    }
                    let _ = reply.send(result);
                }
            }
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
            Command::Shutdown(reply) => {
                // Close admission first, but process every already accepted
                // command before dropping the database and acknowledging.
                receiver.close();
                finished = Some(reply);
                reader.stop();
            }
            #[cfg(test)]
            Command::Barrier { entered, release } => {
                let _ = entered.send(());
                let _ = release.recv();
            }
            #[cfg(test)]
            Command::ReaderBarrier { entered, release } => {
                assert!(
                    reader
                        .submit(ReaderCommand::Barrier { entered, release })
                        .is_ok()
                );
            }
            #[cfg(test)]
            Command::SlowSchemaReader(entered) => {
                assert!(reader.submit(ReaderCommand::SlowNext(entered)).is_ok());
            }
        }
    }
    drop(reader); // Join the read connection before acknowledging shutdown.
    drop(engine);
    if let Some(finished) = finished {
        let _ = finished.send(());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn invalid_read_budgets_are_rejected_before_opening_the_database() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("not-created.duckdb");
        for duration in [
            std::time::Duration::ZERO,
            std::time::Duration::from_millis(300_001),
        ] {
            assert!(matches!(
                Coordinator::start_with_read_timeout(&path, 8, duration),
                Err(CoordinatorError::Database(AnalyticsError::InvalidInput(_)))
            ));
            assert!(!path.exists());
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn native_resource_failures_release_snapshots_and_preserve_coordinated_writes() {
        for spilling in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("resource-errors.duckdb");
            let limits = crate::NativeLimits {
                memory_bytes: 64 * 1024 * 1024,
                max_temp_bytes: if spilling { 1024 * 1024 } else { 0 },
                threads: 1,
                temp_directory: Some(directory.path().join("spill")),
            };
            let (owner, worker) = Coordinator::start_with_limits(
                &path,
                8,
                std::time::Duration::from_secs(30),
                limits.clone(),
            )
            .unwrap();
            owner
                .ingest(tenant(), "before".into(), vec![event()])
                .await
                .unwrap();
            // Force every evaluation and recovery query onto the same worker.
            let held = block_read(&owner).await;
            for operation in 0..3 {
                let (subscription, _) = owner.subscribe(tenant(), query()).await.unwrap();
                owner.reads.resource_next(spilling);
                let result = match operation {
                    0 => owner.query(tenant(), query()).await.map(|_| ()),
                    1 => owner.subscribe(tenant(), query()).await.map(|_| ()),
                    _ => owner.refresh(subscription).await.map(|_| ()),
                };
                assert!(
                    result.is_err(),
                    "expected resource rejection: spilling={spilling}, operation={operation}"
                );
                let error = result.unwrap_err();
                let CoordinatorError::Database(AnalyticsError::Storage(native)) = error else {
                    panic!("expected a native resource failure: {error}");
                };
                let message = native.to_string();
                if spilling {
                    assert!(
                        message.contains("max_temp_directory_size"),
                        "expected spill allowance failure: {message}"
                    );
                } else {
                    assert!(
                        message.contains("Out of Memory"),
                        "expected memory allowance failure: {message}"
                    );
                }
                let mut recovered = event();
                recovered.event_id = format!("after-{operation}");
                let receipt = owner
                    .ingest(tenant(), format!("after-{operation}"), vec![recovered])
                    .await
                    .unwrap();
                let fresh = owner.query(tenant(), query()).await.unwrap();
                assert_eq!(fresh.fresh_through_commit, receipt.commit_id);
                assert_eq!(fresh.rows[0].count, (operation + 2).to_string());
            }
            held.send(()).unwrap();
            worker.shutdown().await.unwrap();
            // Physical reopen also proves snapshot and failed-execution handles
            // no longer hold the file; receipts/rollups remain consistent.
            let reopened = Engine::open_with_limits(&path, &limits).unwrap();
            let result = reopened
                .snapshot()
                .unwrap()
                .timeseries(&tenant(), &query())
                .unwrap();
            assert_eq!(result.rows[0].count, "4");
            assert_eq!(result.fresh_through_commit, "4");
        }
    }

    #[test]
    fn invalid_native_limits_reject_before_database_creation() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("must-not-exist.duckdb");
        assert!(matches!(
            Coordinator::start_with_limits(
                &path,
                8,
                std::time::Duration::from_secs(5),
                crate::NativeLimits {
                    memory_bytes: 0,
                    ..Default::default()
                },
            ),
            Err(CoordinatorError::Database(AnalyticsError::InvalidInput(_)))
        ));
        assert!(!path.exists());
    }

    fn staged_request() -> SchemaDeployment {
        SchemaDeployment {
            request_id: "interruptible".into(),
            expected_version: "0".into(),
            schema: serde_json::json!({"version":1,"tables":{"events":{"kind":"immutable-events","events":{"visit":{"type":"object","fields":{}}}}}}),
        }
    }

    async fn slow_schema_reader(owner: &Coordinator) -> oneshot::Receiver<()> {
        let (entered, ready) = oneshot::channel();
        owner
            .sender
            .try_send(Command::SlowSchemaReader(entered))
            .unwrap();
        ready
    }

    async fn await_active(owner: &Coordinator, tenant: TenantContext) {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let job = owner
                    .schema_stage(tenant.clone(), "interruptible".into(), false)
                    .await
                    .unwrap();
                match job.state {
                    crate::StageState::Active => break,
                    crate::StageState::Validating => {
                        tokio::time::sleep(std::time::Duration::from_millis(5)).await
                    }
                    _ => panic!("unexpected terminal state: {:?}", job.error_code),
                }
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cancellation_interrupts_native_history_work_and_allows_another_tenant_to_deploy() {
        let (owner, worker) = Coordinator::start(":memory:", 16).unwrap();
        let active = owner
            .deploy_schema(tenant(), staged_request())
            .await
            .unwrap();
        let candidate = SchemaDeployment {
            expected_version: "1".into(),
            ..staged_request()
        };
        let ready = slow_schema_reader(&owner).await;
        owner.stage_schema(tenant(), candidate).await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), ready)
            .await
            .unwrap()
            .unwrap();
        let other = TenantContext::new("two").unwrap();
        owner
            .stage_schema(other.clone(), staged_request())
            .await
            .unwrap();
        // Give the native query time to enter execution; this test must stop
        // real DuckDB work rather than merely discard an unstarted page.
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert_eq!(
            owner
                .schema_stage(other.clone(), "interruptible".into(), false)
                .await
                .unwrap()
                .state,
            crate::StageState::Validating
        );
        let cancelled = owner
            .schema_stage(tenant(), "interruptible".into(), true)
            .await
            .unwrap();
        assert_eq!(cancelled.state, crate::StageState::Cancelled);
        let receipt = owner
            .ingest(tenant(), "during-cancellation".into(), vec![event()])
            .await
            .unwrap();
        assert_eq!(receipt.inserted, 1);
        await_active(&owner, other).await;
        assert_eq!(
            owner
                .schema_stage(tenant(), "interruptible".into(), false)
                .await
                .unwrap()
                .state,
            crate::StageState::Cancelled
        );
        assert_eq!(
            owner
                .schema_status(tenant())
                .await
                .unwrap()
                .active
                .unwrap()
                .version,
            active.version
        );
        worker.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shutdown_interrupts_native_history_work_and_preserves_the_pending_job_for_restart() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("interrupted.duckdb");
        let (owner, worker) = Coordinator::start(&path, 8).unwrap();
        let ready = slow_schema_reader(&owner).await;
        owner
            .stage_schema(tenant(), staged_request())
            .await
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), ready)
            .await
            .unwrap()
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        tokio::time::timeout(std::time::Duration::from_secs(5), worker.shutdown())
            .await
            .unwrap()
            .unwrap();
        {
            let mut db = Engine::open(&path).unwrap();
            let job = db.schema_stage(&tenant(), "interruptible").unwrap();
            assert_eq!(job.state, crate::StageState::Validating);
            assert_eq!(job.validated_events, "0");
            assert!(job.receipt.is_none());
            assert_eq!(db.snapshot().unwrap().commit_id(), "0");
        }
        let (owner, worker) = Coordinator::start(&path, 8).unwrap();
        await_active(&owner, tenant()).await;
        worker.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn ingestion_and_queries_progress_while_the_schema_reader_is_blocked() {
        let (owner, worker) = Coordinator::start(":memory:", 8).unwrap();
        let (entered, ready) = oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        owner
            .sender
            .try_send(Command::ReaderBarrier {
                entered,
                release: wait,
            })
            .unwrap();
        ready.await.unwrap();
        let request = SchemaDeployment {
            request_id: "stage".into(),
            expected_version: "0".into(),
            schema: serde_json::json!({"version":1,"tables":{"events":{"kind":"immutable-events","events":{"visit":{"type":"object","fields":{}}}}}}),
        };
        owner.stage_schema(tenant(), request).await.unwrap();
        let receipt = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            owner.ingest(tenant(), "while-scanning".into(), vec![event()]),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(receipt.inserted, 1);
        assert_eq!(
            owner.query(tenant(), query()).await.unwrap().rows[0].count,
            "1"
        );
        assert_eq!(
            owner
                .schema_stage(tenant(), "stage".into(), false)
                .await
                .unwrap()
                .state,
            crate::StageState::Validating
        );
        release.send(()).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if owner
                    .schema_stage(tenant(), "stage".into(), false)
                    .await
                    .unwrap()
                    .state
                    == crate::StageState::Active
                {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        worker.shutdown().await.unwrap();
    }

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
            owner
                .ingest(tenant(), "rejected".into(), vec![event()])
                .await,
            Err(CoordinatorError::Busy)
        ));
        // Read admission is independent even when the mutation queue is full.
        assert!(
            owner
                .query(tenant(), query())
                .await
                .unwrap()
                .rows
                .is_empty()
        );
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

    async fn block_read(owner: &Coordinator) -> std::sync::mpsc::Sender<()> {
        let (entered, ready) = oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        owner
            .reads
            .submit(crate::query_reader::ReadCommand::Barrier {
                tenant: tenant(),
                entered,
                release: wait,
            })
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), ready)
            .await
            .unwrap()
            .unwrap();
        release
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn saturated_read_pool_does_not_block_ingestion_and_shutdown_rejects_queued_reads() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("parallel.duckdb");
        let (owner, worker) = Coordinator::start(&path, 1).unwrap();
        // Both independent workers hold real pinned native snapshots at commit 0.
        let first = block_read(&owner).await;
        let second = block_read(&owner).await;
        let receipt = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            owner.ingest(tenant(), "while-pinned".into(), vec![event()]),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(receipt.commit_id, "1");
        let (reply, result) = oneshot::channel();
        owner
            .reads
            .submit(crate::query_reader::ReadCommand::Query {
                tenant: tenant(),
                query: query(),
                reply,
            })
            .unwrap();
        assert!(matches!(
            owner.query(tenant(), query()).await,
            Err(CoordinatorError::Busy)
        ));
        let shutdown = tokio::spawn(worker.shutdown());
        while !owner.is_stopping() {
            tokio::task::yield_now().await;
        }
        assert!(!shutdown.is_finished());
        assert!(matches!(
            owner.query(tenant(), query()).await,
            Err(CoordinatorError::Unavailable)
        ));
        first.send(()).unwrap();
        second.send(()).unwrap();
        assert!(matches!(
            result.await.unwrap(),
            Err(CoordinatorError::Unavailable)
        ));
        shutdown.await.unwrap().unwrap();
        // Completion includes releasing the pool's native connections/file lock.
        let reopened = Engine::open(&path).unwrap();
        assert_eq!(reopened.snapshot().unwrap().commit_id(), "1");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn blocked_reader_leaves_the_other_reader_and_writer_available() {
        let (owner, worker) = Coordinator::start(":memory:", 4).unwrap();
        let release = block_read(&owner).await;
        let (subscription, initial) = owner.subscribe(tenant(), query()).await.unwrap();
        assert_eq!(initial.fresh_through_commit, "0");
        assert!(initial.rows.is_empty());
        let receipt = owner
            .ingest(tenant(), "late".into(), vec![event()])
            .await
            .unwrap();
        let (_, update) = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            owner.refresh(subscription),
        )
        .await
        .unwrap()
        .unwrap();
        let update = update.unwrap();
        assert_eq!(update.fresh_through_commit, receipt.commit_id);
        assert_eq!(update.rows[0].count, "1");
        release.send(()).unwrap();
        worker.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn native_deadlines_release_query_and_subscription_snapshots_without_owner_progress() {
        let (owner, worker) =
            Coordinator::start_with_read_timeout(":memory:", 8, std::time::Duration::from_secs(1))
                .unwrap();
        owner
            .ingest(tenant(), "write".into(), vec![event()])
            .await
            .unwrap();
        // Force every evaluation onto the same remaining worker. The mutation
        // owner is also blocked: interruption cannot depend on its scheduler.
        let held_reader = block_read(&owner).await;
        let held_owner = block(&owner).await;
        for operation in 0..3 {
            let (subscription, _) = owner.subscribe(tenant(), query()).await.unwrap();
            let completed_before = owner.read_telemetry()["snapshotCleanup"]["count"]
                .as_u64()
                .unwrap();
            let ready = owner.slow_next_read();
            let caller = owner.clone();
            let running = tokio::spawn(async move {
                match operation {
                    0 => caller.query(tenant(), query()).await.map(|_| ()),
                    1 => caller.subscribe(tenant(), query()).await.map(|_| ()),
                    _ => caller.refresh(subscription).await.map(|_| ()),
                }
            });
            assert_eq!(
                tokio::time::timeout(std::time::Duration::from_secs(5), ready)
                    .await
                    .unwrap()
                    .unwrap(),
                "1"
            );
            assert_eq!(owner.read_telemetry()["activeSnapshots"], 1);
            let error = tokio::time::timeout(std::time::Duration::from_secs(5), running)
                .await
                .unwrap()
                .unwrap();
            assert!(matches!(error, Err(CoordinatorError::ReadDeadlineExceeded)));
            let metrics = owner.read_telemetry();
            assert_eq!(metrics["activeSnapshots"], 0);
            assert_eq!(metrics["snapshotCleanup"]["count"], completed_before + 1);
            assert_eq!(metrics["stopToRelease"]["deadline"]["count"], operation + 1);
            assert!(
                metrics["stopToRelease"]["deadline"]["maxUs"]
                    .as_u64()
                    .unwrap()
                    > 0
            );
            assert_eq!(metrics["stopToRelease"]["cancelled"]["count"], 0);
            assert_eq!(metrics["stoppingSnapshots"], 0);
            assert!(metrics["oldestSnapshotAgeUs"].is_null());
            assert!(metrics["oldestStoppingSnapshotAgeUs"].is_null());
            let fresh = owner.query(tenant(), query()).await.unwrap();
            assert_eq!(fresh.fresh_through_commit, "1");
            assert_eq!(fresh.rows[0].count, "1");
        }
        held_owner.send(()).unwrap();
        held_reader.send(()).unwrap();
        assert!(
            owner
                .ingest(tenant(), "write".into(), vec![event()])
                .await
                .unwrap()
                .replayed
        );
        worker.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dropping_an_awaiting_read_interrupts_native_work_before_its_deadline() {
        let (owner, worker) =
            Coordinator::start_with_read_timeout(":memory:", 8, std::time::Duration::from_secs(30))
                .unwrap();
        let held_reader = block_read(&owner).await;
        for index in 0..3 {
            let ready = owner.slow_next_read();
            let caller = owner.clone();
            let running = tokio::spawn(async move { caller.query(tenant(), query()).await });
            ready.await.unwrap();
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            let metrics = owner.read_telemetry();
            assert_eq!(metrics["activeSnapshots"], 1);
            assert!(metrics["oldestSnapshotAgeUs"].as_u64().unwrap() >= 50_000);
            assert_eq!(metrics["stoppingSnapshots"], 0);
            assert_eq!(metrics["stopToRelease"]["cancelled"]["count"], index);
            let writer = owner.clone();
            let mutation = tokio::spawn(async move {
                writer
                    .ingest(tenant(), format!("during-abort-{index}"), vec![event()])
                    .await
            });
            running.abort();
            assert!(running.await.unwrap_err().is_cancelled());
            let receipt = mutation.await.unwrap().unwrap();
            // The other reader is pinned. Completion requires the interrupted
            // worker to clean up and serve another request within this fixture.
            let fresh = tokio::time::timeout(
                std::time::Duration::from_secs(3),
                owner.query(tenant(), query()),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(fresh.rows[0].count, "1");
            assert_eq!(fresh.fresh_through_commit, receipt.commit_id);
            let metrics = owner.read_telemetry();
            assert_eq!(metrics["stopToRelease"]["cancelled"]["count"], index + 1);
            assert_eq!(metrics["stopToRelease"]["deadline"]["count"], 0);
            assert_eq!(metrics["stoppingSnapshots"], 0);
            assert!(metrics["oldestSnapshotAgeUs"].is_null());
            assert!(metrics["oldestStoppingSnapshotAgeUs"].is_null());
        }
        held_reader.send(()).unwrap();
        worker.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn analytical_deadline_includes_time_waiting_in_the_read_queue() {
        let (owner, worker) = Coordinator::start_with_read_timeout(
            ":memory:",
            1,
            std::time::Duration::from_millis(50),
        )
        .unwrap();
        let first = block_read(&owner).await;
        let second = block_read(&owner).await;
        let (reply, result) = oneshot::channel();
        owner
            .reads
            .submit(crate::query_reader::ReadCommand::Query {
                tenant: tenant(),
                query: query(),
                reply,
            })
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        first.send(()).unwrap();
        second.send(()).unwrap();
        assert!(matches!(
            result.await.unwrap(),
            Err(CoordinatorError::ReadDeadlineExceeded)
        ));
        worker.shutdown().await.unwrap();
        let metrics = owner.read_telemetry();
        assert_eq!(metrics["activeSnapshots"], 0);
        assert!(metrics["oldestSnapshotAgeUs"].is_null());
        // Expiry while queued never becomes a native stop-to-release sample.
        assert_eq!(metrics["stopToRelease"]["deadline"]["count"], 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shutdown_interrupts_an_analytical_snapshot_and_releases_the_database_file() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("cancel-read.duckdb");
        let (owner, worker) =
            Coordinator::start_with_read_timeout(&path, 8, std::time::Duration::from_secs(30))
                .unwrap();
        let receipt = owner
            .ingest(tenant(), "before".into(), vec![event()])
            .await
            .unwrap();
        let ready = owner.slow_next_read();
        let caller = owner.clone();
        let running = tokio::spawn(async move { caller.query(tenant(), query()).await });
        ready.await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        tokio::time::timeout(std::time::Duration::from_secs(5), worker.shutdown())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            running.await.unwrap(),
            Err(CoordinatorError::Unavailable)
        ));
        let metrics = owner.read_telemetry();
        assert_eq!(metrics["stopToRelease"]["shutdown"]["count"], 1);
        assert_eq!(metrics["stopToRelease"]["cancelled"]["count"], 0);
        assert_eq!(metrics["activeSnapshots"], 0);
        assert!(metrics["oldestSnapshotAgeUs"].is_null());
        assert!(metrics["oldestStoppingSnapshotAgeUs"].is_null());
        let mut reopened = Engine::open(&path).unwrap();
        assert_eq!(reopened.snapshot().unwrap().commit_id(), receipt.commit_id);
        assert!(
            reopened
                .ingest(&tenant(), "before", &[event()])
                .unwrap()
                .replayed
        );
    }
}
