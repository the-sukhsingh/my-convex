//! One bounded, read-only-by-construction worker. Progress writes belong to owner.
use crate::{
    AnalyticsError,
    schema_definition::SchemaDefinition,
    schema_staging::{StagePage, StageProgress, StageWork},
};
use duckdb::{Connection, params};
use std::{
    collections::VecDeque,
    sync::mpsc::{SyncSender, sync_channel},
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
}

pub(crate) struct SchemaReader {
    sender: Option<SyncSender<ReaderCommand>>,
    pub results: mpsc::Receiver<StagePage>,
    thread: Option<JoinHandle<()>>,
}
impl SchemaReader {
    pub fn start(connection: Connection) -> std::io::Result<Self> {
        let (sender, work) = sync_channel(1);
        let (results, received) = mpsc::channel(1);
        let thread = std::thread::Builder::new()
            .name("analytics-schema-reader".into())
            .spawn(move || {
                let mut sizes: VecDeque<(String, String, usize)> = VecDeque::new();
                while let Ok(command) = work.recv() {
                    match command {
                        ReaderCommand::Page(work) => {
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
                                page_size(&connection, &work).inspect(|size| {
                                    if sizes.len() == 16 {
                                        sizes.pop_front();
                                    }
                                    sizes.push_back((work.tenant.clone(), work.id.clone(), *size));
                                })
                            };
                            let result = size.and_then(|size| scan_sized(&connection, &work, size));
                            if results.blocking_send(StagePage { work, result }).is_err() {
                                break;
                            }
                        }
                        #[cfg(test)]
                        ReaderCommand::Barrier { entered, release } => {
                            let _ = entered.send(());
                            let _ = release.recv();
                        }
                    }
                }
            })?;
        Ok(Self {
            sender: Some(sender),
            results: received,
            thread: Some(thread),
        })
    }
    pub fn submit(&self, command: ReaderCommand) -> Result<(), ()> {
        self.sender
            .as_ref()
            .ok_or(())?
            .try_send(command)
            .map_err(|_| ())
    }
}
impl Drop for SchemaReader {
    fn drop(&mut self) {
        self.sender.take();
        self.results.close(); // Unblock a sender before joining the native thread.
        if let Some(thread) = self.thread.take() {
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
    scan_sized(connection, work, 128)
}

fn scan_sized(
    connection: &Connection,
    work: &StageWork,
    page_size: usize,
) -> Result<StageProgress, &'static str> {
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
