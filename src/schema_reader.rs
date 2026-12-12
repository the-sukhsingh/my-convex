//! One bounded, read-only-by-construction worker. Progress writes belong to owner.
use crate::{
    AnalyticsError,
    schema_definition::SchemaDefinition,
    schema_staging::{StagePage, StageProgress, StageWork},
};
use duckdb::{Connection, params};
use std::{
    collections::VecDeque,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc::{SyncSender, sync_channel},
    },
    thread::JoinHandle,
    time::{Duration, Instant},
};
use tokio::sync::mpsc;

pub(crate) enum ReaderCommand {
    Page(StageWork),
    #[cfg(test)]
    Barrier {
        entered: tokio::sync::oneshot::Sender<()>,
        release: std::sync::mpsc::Receiver<()>,
    },
    #[cfg(test)]
    SlowNext(tokio::sync::oneshot::Sender<()>),
}

struct ActivePage {
    tenant: String,
    id: String,
    cancelled: Arc<AtomicBool>,
}

/// This handle belongs only to the read connection, never to the writer.
struct Cancellation {
    active: Mutex<Option<ActivePage>>,
    interrupt: Arc<duckdb::InterruptHandle>,
}
impl Cancellation {
    fn cancel(&self, key: Option<(&str, &str)>) -> bool {
        let active = self.active.lock().unwrap();
        if let Some(page) = active.as_ref()
            && key.is_none_or(|(tenant, id)| page.tenant == tenant && page.id == id)
        {
            page.cancelled.store(true, Ordering::Release);
            // Keep identity locked until interrupt returns. A stale request
            // cannot interrupt a replacement job on the reused connection.
            self.interrupt.interrupt();
            return true;
        }
        false
    }
    fn retry(&self) {
        let active = self.active.lock().unwrap();
        if let Some(page) = active.as_ref()
            && page.cancelled.load(Ordering::Acquire)
        {
            // DuckDB can reset an interrupt at query startup. Repeat while the
            // same cancelled page owns the connection to cover that race.
            self.interrupt.interrupt();
        }
    }
}

pub(crate) struct SchemaReader {
    sender: Option<SyncSender<ReaderCommand>>,
    pub results: mpsc::Receiver<StagePage>,
    thread: Option<JoinHandle<()>>,
    cancellation: Arc<Cancellation>,
}
impl SchemaReader {
    pub fn start(connection: Connection) -> std::io::Result<Self> {
        let (sender, work) = sync_channel(1);
        let (results, received) = mpsc::channel(1);
        let cancellation = Arc::new(Cancellation {
            active: Mutex::new(None),
            interrupt: connection.interrupt_handle(),
        });
        let control = cancellation.clone();
        let thread = std::thread::Builder::new()
            .name("analytics-schema-reader".into())
            .spawn(move || {
                let mut sizes: VecDeque<(String, String, usize)> = VecDeque::new();
                #[cfg(test)]
                let mut slow_next = None;
                while let Ok(command) = work.recv() {
                    match command {
                        ReaderCommand::Page(work) => {
                            let cancelled = control
                                .active
                                .lock()
                                .unwrap()
                                .as_ref()
                                .unwrap()
                                .cancelled
                                .clone();
                            #[cfg(test)]
                            if let Some(entered) = slow_next.take() {
                                let entered: tokio::sync::oneshot::Sender<()> = entered;
                                let _ = entered.send(());
                                let _ = connection.query_row(
                                    "SELECT sum(sin(i::DOUBLE)) FROM range(1000000000) r(i)",
                                    [],
                                    |row| row.get::<_, f64>(0),
                                );
                            }
                            // Width is stable for the immutable baseline. Keep
                            // a bounded LRU so small events do not incur one
                            // full scan/checkpoint per 128 rows indefinitely.
                            let size = if let Some(index) =
                                sizes.iter().position(|(tenant, id, _)| {
                                    tenant == &work.tenant && id == &work.id
                                }) {
                                let entry = sizes.remove(index).unwrap();
                                let size = entry.2;
                                sizes.push_back(entry);
                                Ok(size)
                            } else {
                                check_cancelled(&cancelled)
                                    .and_then(|()| page_size(&connection, &work))
                                    .inspect(|size| {
                                        if sizes.len() == 16 {
                                            sizes.pop_front();
                                        }
                                        sizes.push_back((
                                            work.tenant.clone(),
                                            work.id.clone(),
                                            *size,
                                        ));
                                    })
                            };
                            let result = size
                                .and_then(|size| scan_sized(&connection, &work, size, &cancelled));
                            let result = if cancelled.load(Ordering::Acquire) {
                                Err("cancelled")
                            } else {
                                result
                            };
                            control.active.lock().unwrap().take();
                            if results.blocking_send(StagePage { work, result }).is_err() {
                                break;
                            }
                        }
                        #[cfg(test)]
                        ReaderCommand::Barrier { entered, release } => {
                            let _ = entered.send(());
                            let _ = release.recv();
                        }
                        #[cfg(test)]
                        ReaderCommand::SlowNext(entered) => slow_next = Some(entered),
                    }
                }
            })?;
        Ok(Self {
            sender: Some(sender),
            results: received,
            thread: Some(thread),
            cancellation,
        })
    }
    pub fn submit(&self, command: ReaderCommand) -> Result<(), ()> {
        let mut active = self.cancellation.active.lock().unwrap();
        let page = match &command {
            ReaderCommand::Page(work) => {
                if active.is_some() {
                    return Err(());
                }
                *active = Some(ActivePage {
                    tenant: work.tenant.clone(),
                    id: work.id.clone(),
                    cancelled: Arc::new(AtomicBool::new(false)),
                });
                true
            }
            #[cfg(test)]
            _ => false,
        };
        let result = self
            .sender
            .as_ref()
            .ok_or(())?
            .try_send(command)
            .map_err(|_| ());
        if result.is_err() && page {
            active.take();
        }
        result
    }
    pub fn cancel(&self, tenant: &str, id: &str) -> bool {
        self.cancellation.cancel(Some((tenant, id)))
    }
    pub fn retry_cancellation(&self) {
        self.cancellation.retry();
    }
    pub fn stop(&self) {
        self.cancellation.cancel(None);
    }
}
impl Drop for SchemaReader {
    fn drop(&mut self) {
        self.sender.take();
        self.results.close(); // Unblock a sender before joining the native thread.
        self.stop();
        if let Some(thread) = self.thread.take() {
            while !thread.is_finished() {
                self.retry_cancellation();
                std::thread::park_timeout(Duration::from_millis(10));
            }
            let _ = thread.join();
        }
    }
}

fn page_size(connection: &Connection, work: &StageWork) -> Result<usize, &'static str> {
    let width: i64 = connection.query_row(
        "SELECT coalesce(max(octet_length(encode(e.properties_json))), 1) FROM events e
         LEFT JOIN event_ingestion_commits c ON c.tenant_id = e.tenant_id AND c.event_id = e.event_id
         WHERE e.tenant_id = ? AND (c.commit_id IS NULL OR c.commit_id <= ?)",
        params![work.tenant, work.baseline], |row| row.get(0)).map_err(|_| "reader_error")?;
    let width = usize::try_from(width.max(1)).map_err(|_| "reader_error")?;
    Ok((4 * 1_048_576 / width).clamp(1, 4096))
}

#[cfg(test)]
pub(crate) fn scan(
    connection: &Connection,
    work: &StageWork,
) -> Result<StageProgress, &'static str> {
    scan_sized(connection, work, 128, &AtomicBool::new(false))
}

fn check_cancelled(cancelled: &AtomicBool) -> Result<(), &'static str> {
    if cancelled.load(Ordering::Acquire) {
        Err("cancelled")
    } else {
        Ok(())
    }
}

fn scan_sized(
    connection: &Connection,
    work: &StageWork,
    page_size: usize,
    cancelled: &AtomicBool,
) -> Result<StageProgress, &'static str> {
    check_cancelled(cancelled)?;
    let schema = SchemaDefinition::parse(
        &serde_json::from_str(&work.schema_json).map_err(|_| "invalid_catalog")?,
    )
    .map_err(|_| "invalid_catalog")?;
    // Every query gets a short native snapshot. Baseline rows are immutable;
    // newer rows are excluded here and checked by the transactional forward guard.
    let mut statement = connection
        .prepare(
            "SELECT e.event_id, e.event_name, e.properties_json FROM events e
        LEFT JOIN event_ingestion_commits c ON c.tenant_id = e.tenant_id AND c.event_id = e.event_id
        WHERE e.tenant_id = ? AND (c.commit_id IS NULL OR c.commit_id <= ?) AND e.event_id > ? ORDER BY e.event_id LIMIT ?",
        )
        .map_err(|_| "reader_error")?;
    let mut rows = statement
        .query(params![
            work.tenant,
            work.baseline,
            work.after,
            page_size as i64
        ])
        .map_err(|_| "reader_error")?;
    // Native query time does not consume the cooperative validation slice:
    // otherwise slow I/O would reduce every page to one row indefinitely.
    let started = Instant::now();
    let mut progress = StageProgress {
        after: work.after.clone(),
        rows: 0,
        bytes: 0,
        done: false,
    };
    let mut budget = 4_000_000;
    while let Some(row) = rows.next().map_err(|_| "reader_error")? {
        check_cancelled(cancelled)?;
        let id: String = row.get(0).map_err(|_| "reader_error")?;
        let name: String = row.get(1).map_err(|_| "reader_error")?;
        let properties: String = row.get(2).map_err(|_| "reader_error")?;
        let result = schema.accepts(
            &name,
            &serde_json::from_str(&properties).map_err(|_| "invalid_catalog")?,
            &mut budget,
        );
        match result {
            Ok(true) => {}
            Ok(false) => return Err("candidate_mismatch"),
            Err(AnalyticsError::SchemaLimit(_)) if progress.rows > 0 => return Ok(progress),
            Err(AnalyticsError::SchemaLimit(_)) => return Err("validation_budget"),
            Err(_) => return Err("reader_error"),
        }
        progress.after = id;
        progress.rows += 1;
        progress.bytes += properties.len() as i64;
        if progress.rows >= page_size as i64
            || progress.bytes >= 4 * 1_048_576
            || started.elapsed() >= Duration::from_millis(50)
        {
            return Ok(progress);
        }
    }
    progress.done = true;
    Ok(progress)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Engine;

    fn work(id: &str) -> StageWork {
        StageWork {
            tenant: "one".into(), id: id.into(), after: String::new(), baseline: 0,
            schema_json: serde_json::json!({"version":1,"tables":{"events":{"kind":"immutable-events","events":{"visit":{"type":"object","fields":{}}}}}}).to_string(),
        }
    }

    #[tokio::test]
    async fn cancelling_a_queued_page_skips_it_and_never_interrupts_a_replacement() {
        let db = Engine::open(":memory:").unwrap();
        let mut reader = SchemaReader::start(db.schema_reader_connection().unwrap()).unwrap();
        let (entered, ready) = tokio::sync::oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel();
        reader
            .submit(ReaderCommand::Barrier {
                entered,
                release: wait,
            })
            .unwrap();
        ready.await.unwrap();
        reader.submit(ReaderCommand::Page(work("old"))).unwrap();
        reader.cancel("different-tenant", "old");
        assert!(
            !reader
                .cancellation
                .active
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .cancelled
                .load(Ordering::Acquire)
        );
        reader.cancel("one", "old");
        release.send(()).unwrap();
        let page = tokio::time::timeout(Duration::from_secs(5), reader.results.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(page.result, Err("cancelled")));
        reader.submit(ReaderCommand::Page(work("new"))).unwrap();
        reader.cancel("one", "old");
        reader.retry_cancellation();
        let page = tokio::time::timeout(Duration::from_secs(5), reader.results.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(page.result.unwrap().done);
    }
}
