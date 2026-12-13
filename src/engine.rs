use std::{collections::BTreeMap, path::Path};

use crate::schema_staging::{StagePage, StageWork};
use crate::{
    SchemaDeployment, SchemaReceipt, SchemaStage, SchemaStatus, schema_catalog, schema_staging,
};
use duckdb::{Connection, OptionalExt, params};
use sha2::{Digest, Sha256};

use crate::model::{
    AnalyticsError, Event, IngestReceipt, MAX_RESULT_ROWS, QueryResult, TenantContext,
    TimeseriesQuery, TimeseriesRow, encode_batch, validate_identifier,
};

/// One owner serializes writes through `&mut self`. No raw SQL or writable
/// connection escapes this API. Transports must put this owner behind one queue.
pub struct Engine {
    connection: Connection,
    #[cfg(test)]
    fail_after_source: bool,
    #[cfg(test)]
    fail_after_schema: bool,
}

impl Engine {
    pub fn engine_version(&self) -> Result<String, AnalyticsError> {
        Ok(self.connection.version()?)
    }

    pub fn open(path: impl AsRef<Path>) -> Result<Self, AnalyticsError> {
        Self::open_with_limits(path, &crate::NativeLimits::default())
    }

    /// Apply instance-wide budgets before catalog initialization or cloning any
    /// connections. Native memory is a buffer-manager budget, not an RSS cap.
    pub fn open_with_limits(
        path: impl AsRef<Path>,
        limits: &crate::NativeLimits,
    ) -> Result<Self, AnalyticsError> {
        let mut connection = Connection::open_with_flags(path, limits.config()?)?;
        // In pinned DuckDB 1.4.4, opening configuration records the swap limit
        // but StandardBufferManager does not inherit it. SET updates the real
        // spill manager before our catalog writes or any reader connections.
        // Only a validated integer enters this fixed statement; paths stay in
        // the native config API. Native WAL recovery happens inside open above.
        connection.execute_batch(&format!(
            "SET GLOBAL max_temp_directory_size = '{}B'",
            limits.max_temp_bytes,
        ))?;
        {
            let transaction = connection.transaction()?;
            transaction.execute_batch(include_str!("schema.sql"))?;
            let version: i32 = transaction.query_row(
                "SELECT schema_version FROM catalog WHERE singleton = true",
                [],
                |row| row.get(0),
            )?;
            if version == 1 {
                transaction.execute_batch(include_str!("schema_v2.sql"))?;
            } else if version != 2 && version != 3 {
                return Err(AnalyticsError::InvalidInput(format!(
                    "unsupported database schema version {version}"
                )));
            }
            if version <= 2 {
                transaction.execute_batch(include_str!("schema_v3.sql"))?;
            }
            transaction.commit()?;
        }
        // Staging is connection-local, bounded by validation, and participates
        // in the same native transaction as the source and derived tables.
        connection.execute_batch(
            "CREATE TEMP TABLE incoming AS
                SELECT tenant_id, event_id, subject_id, event_name, event_time_ms,
                       amount_micros, properties_json, payload_hash FROM events WHERE false;
             CREATE TEMP TABLE new_events AS SELECT * FROM incoming WHERE false;",
        )?;
        Ok(Self {
            connection,
            #[cfg(test)]
            fail_after_source: false,
            #[cfg(test)]
            fail_after_schema: false,
        })
    }

    pub fn ingest(
        &mut self,
        tenant: &TenantContext,
        request_id: &str,
        events: &[Event],
    ) -> Result<IngestReceipt, AnalyticsError> {
        validate_identifier("request ID", request_id)?;
        let payload = encode_batch(events)?;
        let request_hash = fingerprint(&payload);
        let mut unique = BTreeMap::new();
        for event in events {
            if let Some(previous) = unique.insert(&event.event_id, event)
                && previous != event
            {
                return Err(AnalyticsError::Conflict(
                    "an event ID appears with different payloads in the same batch".into(),
                ));
            }
        }

        let transaction = self.connection.transaction()?;
        let previous = transaction
            .query_row(
                "SELECT payload_hash, commit_id, inserted, duplicates FROM receipts
                 WHERE tenant_id = ? AND request_id = ?",
                params![tenant.id(), request_id],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, u32>(2)?,
                        row.get::<_, u32>(3)?,
                    ))
                },
            )
            .optional()?;
        if let Some((hash, commit, inserted, duplicates)) = previous {
            if hash != request_hash {
                return Err(AnalyticsError::Conflict(
                    "request ID was already committed with a different payload".into(),
                ));
            }
            // Dropping this read-only transaction rolls it back without a new commit.
            return Ok(IngestReceipt {
                commit_id: commit.to_string(),
                inserted,
                duplicates,
                replayed: true,
            });
        }

        // Request replays above return their original receipt. Every new write,
        // including direct local/CLI ingestion, checks the current catalog inside
        // the same transaction, before touching source, rollups or receipts.
        schema_catalog::validate_events(&transaction, tenant, events)?;
        transaction.execute_batch("DELETE FROM incoming; DELETE FROM new_events;")?;
        {
            let mut appender = transaction.appender("incoming")?;
            for event in unique.values() {
                let properties = serde_json::to_string(&event.properties)?;
                let event_hash = fingerprint(&serde_json::to_vec(event)?);
                appender.append_row(params![
                    tenant.id(),
                    event.event_id,
                    event.subject_id,
                    event.event,
                    event.event_time_ms,
                    event.amount_micros,
                    properties,
                    event_hash,
                ])?;
            }
            appender.flush()?;
        }

        let conflicting: i64 = transaction.query_row(
            "SELECT count(*) FROM incoming i JOIN events e
             ON e.tenant_id = i.tenant_id AND e.event_id = i.event_id
             WHERE e.payload_hash <> i.payload_hash",
            [],
            |row| row.get(0),
        )?;
        if conflicting != 0 {
            return Err(AnalyticsError::Conflict(
                "an event ID was already committed with a different payload".into(),
            ));
        }

        transaction.execute_batch(
            "INSERT INTO new_events
                SELECT i.* FROM incoming i WHERE NOT EXISTS
                    (SELECT 1 FROM events e
                     WHERE e.tenant_id = i.tenant_id AND e.event_id = i.event_id);
             INSERT INTO events
                (tenant_id, event_id, subject_id, event_name, event_time_ms,
                 amount_micros, properties_json, payload_hash)
                SELECT * FROM new_events;
             INSERT INTO event_ingestion_commits
                SELECT tenant_id, event_id, (SELECT commit_id + 1 FROM catalog WHERE singleton = true) FROM new_events;",
        )?;

        schema_staging::validate_incoming(&transaction, tenant, events)?;

        #[cfg(test)]
        if self.fail_after_source {
            return Err(AnalyticsError::InvalidInput(
                "injected failure after source write".into(),
            ));
        }

        transaction.execute_batch(
            "INSERT INTO minute_rollups
                SELECT tenant_id, (event_time_ms // 60000) * 60000, event_name,
                       count(*), coalesce(sum(amount_micros::HUGEINT), 0)
                FROM new_events GROUP BY 1, 2, 3
             ON CONFLICT (tenant_id, bucket_start_ms, event_name) DO UPDATE SET
                event_count = minute_rollups.event_count + excluded.event_count,
                amount_micros = minute_rollups.amount_micros + excluded.amount_micros;
             UPDATE catalog SET commit_id = commit_id + 1 WHERE singleton = true;",
        )?;
        let commit: i64 = transaction.query_row(
            "SELECT commit_id FROM catalog WHERE singleton = true",
            [],
            |row| row.get(0),
        )?;
        let inserted: u32 =
            transaction.query_row("SELECT count(*) FROM new_events", [], |row| row.get(0))?;
        let duplicates = events.len() as u32 - inserted;
        if inserted > 0 {
            transaction.execute(
                "INSERT INTO change_journal (commit_id, tenant_id, min_event_time_ms, max_event_time_ms, inserted)
                 SELECT ?, ?, min(event_time_ms), max(event_time_ms), count(*) FROM new_events",
                params![commit, tenant.id()],
            )?;
        }
        transaction.execute(
            "INSERT INTO receipts VALUES (?, ?, ?, ?, ?, ?)",
            params![
                tenant.id(),
                request_id,
                request_hash,
                commit,
                inserted,
                duplicates
            ],
        )?;
        // Do not acknowledge before this succeeds. Native transaction rollback
        // handles every earlier error, including appender and rollup failures.
        transaction.commit()?;
        Ok(IngestReceipt {
            commit_id: commit.to_string(),
            inserted,
            duplicates,
            replayed: false,
        })
    }

    pub fn schema_status(
        &mut self,
        tenant: &TenantContext,
    ) -> Result<SchemaStatus, AnalyticsError> {
        let tx = self.connection.transaction()?;
        schema_catalog::status(&tx, tenant)
    }

    pub fn stage_schema(
        &mut self,
        tenant: &TenantContext,
        request: &SchemaDeployment,
    ) -> Result<SchemaStage, AnalyticsError> {
        let tx = self.connection.transaction()?;
        let job = schema_staging::start(&tx, tenant, request)?;
        tx.commit()?;
        Ok(job)
    }
    pub fn schema_stage(
        &mut self,
        tenant: &TenantContext,
        id: &str,
    ) -> Result<SchemaStage, AnalyticsError> {
        let tx = self.connection.transaction()?;
        schema_staging::get(&tx, tenant, id)
    }
    pub fn cancel_schema_stage(
        &mut self,
        tenant: &TenantContext,
        id: &str,
    ) -> Result<SchemaStage, AnalyticsError> {
        let tx = self.connection.transaction()?;
        let job = schema_staging::cancel(&tx, tenant, id)?;
        tx.commit()?;
        Ok(job)
    }
    pub(crate) fn schema_reader_connection(&self) -> Result<Connection, AnalyticsError> {
        Ok(self.connection.try_clone()?)
    }
    pub(crate) fn next_schema_work(
        &mut self,
        after: &(String, String),
    ) -> Result<Option<StageWork>, AnalyticsError> {
        let tx = self.connection.transaction()?;
        schema_staging::next(&tx, after)
    }
    pub(crate) fn apply_schema_page(
        &mut self,
        page: &StagePage,
    ) -> Result<Option<String>, AnalyticsError> {
        let tx = self.connection.transaction()?;
        let result = schema_staging::apply(&tx, page)?;
        #[cfg(test)]
        if self.fail_after_schema && result.is_some() {
            return Err(AnalyticsError::InvalidInput(
                "injected staged activation failure".into(),
            ));
        }
        tx.commit()?;
        Ok(result)
    }
    pub(crate) fn fail_schema_reader(&mut self) -> Result<(), AnalyticsError> {
        let tx = self.connection.transaction()?;
        schema_staging::reader_failed(&tx)?;
        tx.commit()?;
        Ok(())
    }

    pub fn deploy_schema(
        &mut self,
        tenant: &TenantContext,
        request: &SchemaDeployment,
    ) -> Result<SchemaReceipt, AnalyticsError> {
        request.validate()?;
        let tx = self.connection.transaction()?;
        let receipt = schema_catalog::deploy(&tx, tenant, request)?;
        #[cfg(test)]
        if self.fail_after_schema && !receipt.replayed {
            return Err(AnalyticsError::InvalidInput(
                "injected failure after schema writes".into(),
            ));
        }
        if !receipt.replayed {
            tx.commit()?;
        }
        Ok(receipt)
    }

    /// Opening a read transaction and reading catalog pins a real native
    /// snapshot. All queries on the returned object share that snapshot.
    pub fn snapshot(&self) -> Result<Snapshot, AnalyticsError> {
        Snapshot::open(self.connection.try_clone()?)
    }
}

pub struct Snapshot {
    connection: Connection,
    pub(crate) commit_id: i64,
    registration: Option<crate::read_control::Registration>,
    // Field order is significant: record completion after connection Drop.
    read_span: Option<crate::read_metrics::SnapshotSpan>,
}

impl Snapshot {
    #[cfg(test)]
    pub(crate) fn test_long_read(&self) -> Result<(), AnalyticsError> {
        self.connection.query_row(
            "SELECT sum(sin(i::DOUBLE)) FROM range(1000000000) r(i)",
            [],
            |row| row.get::<_, f64>(0),
        )?;
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn test_resource_read(&self, spilling: bool) -> Result<i64, AnalyticsError> {
        // Fixed internal fixtures; no client SQL or runtime settings API.
        if spilling {
            // Pinned DuckDB's session-local testing setting forces actual spill
            // I/O, independently of operator estimates and available memory.
            self.connection
                .execute_batch("SET debug_force_external = true")?;
            // Keep ORDER BY at the top level. An order-insensitive outer SUM
            // can let the optimizer remove the sort we are trying to exercise.
            let mut statement = self.connection.prepare(
                "SELECT repeat(md5(i::VARCHAR), 4) AS value FROM range(1000000) r(i) ORDER BY value",
            )?;
            let mut rows = statement.query([])?;
            let mut length = 0;
            while let Some(row) = rows.next()? {
                length += row.get::<_, String>(0)?.len() as i64;
            }
            return Ok(length);
        }
        Ok(self.connection.query_row(
            "SELECT sum(n)::BIGINT FROM (
                SELECT i, count(*) AS n FROM range(4000000) r(i) GROUP BY i) groups",
            [],
            |row| row.get(0),
        )?)
    }

    pub(crate) fn open(connection: Connection) -> Result<Self, AnalyticsError> {
        Self::open_registered(connection, None, None)
    }

    pub(crate) fn open_cancellable(
        connection: Connection,
        registration: crate::read_control::Registration,
        metrics: Option<std::sync::Arc<crate::read_metrics::ReadMetrics>>,
    ) -> Result<Self, AnalyticsError> {
        Self::open_registered(connection, Some(registration), metrics)
    }

    fn open_registered(
        connection: Connection,
        registration: Option<crate::read_control::Registration>,
        metrics: Option<std::sync::Arc<crate::read_metrics::ReadMetrics>>,
    ) -> Result<Self, AnalyticsError> {
        // Construct the guard before BEGIN/catalog reads. Even an opening error
        // must unregister interruption before the native connection disconnects.
        let read_span = metrics.map(|metrics| {
            metrics.start_snapshot(
                registration
                    .as_ref()
                    .map(crate::read_control::Registration::control),
            )
        });
        let mut snapshot = Self {
            connection,
            commit_id: 0,
            registration,
            read_span,
        };
        snapshot.connection.execute_batch("BEGIN TRANSACTION")?;
        snapshot.commit_id = snapshot.connection.query_row(
            "SELECT commit_id FROM catalog WHERE singleton = true",
            [],
            |row| row.get(0),
        )?;
        Ok(snapshot)
    }

    pub fn commit_id(&self) -> String {
        self.commit_id.to_string()
    }

    /// Sparse, UTC, minute-aligned buckets over [from_ms, to_ms).
    pub fn timeseries(
        &self,
        tenant: &TenantContext,
        query: &TimeseriesQuery,
    ) -> Result<QueryResult, AnalyticsError> {
        query.validate()?;
        let mut statement = self.connection.prepare(
            "SELECT bucket_start_ms, event_name, event_count::VARCHAR, amount_micros::VARCHAR
             FROM minute_rollups WHERE tenant_id = ? AND bucket_start_ms >= ?
                AND bucket_start_ms < ? AND (?::VARCHAR IS NULL OR event_name = ?::VARCHAR)
             ORDER BY bucket_start_ms, event_name LIMIT ?",
        )?;
        let rows = statement
            .query_map(
                params![
                    tenant.id(),
                    query.from_ms,
                    query.to_ms,
                    query.event,
                    query.event,
                    (MAX_RESULT_ROWS + 1) as i64
                ],
                |row| {
                    Ok(TimeseriesRow {
                        bucket_start_ms: row.get(0)?,
                        event: row.get(1)?,
                        count: row.get(2)?,
                        total_amount_micros: row.get(3)?,
                    })
                },
            )?
            .collect::<Result<Vec<_>, _>>()?;
        if rows.len() > MAX_RESULT_ROWS {
            return Err(AnalyticsError::InvalidInput(
                "query exceeds the 10,000-row result limit".into(),
            ));
        }
        Ok(QueryResult {
            fresh_through_commit: self.commit_id(),
            rows,
        })
    }

    pub(crate) fn overlaps_since(
        &self,
        tenant: &TenantContext,
        query: &TimeseriesQuery,
        after: i64,
    ) -> Result<bool, AnalyticsError> {
        Ok(self.connection.query_row(
            "SELECT EXISTS (SELECT 1 FROM change_journal
             WHERE commit_id > ? AND commit_id <= ? AND tenant_id = ?
               AND kind = 'events' AND max_event_time_ms >= ? AND min_event_time_ms < ?)",
            params![
                after,
                self.commit_id,
                tenant.id(),
                query.from_ms,
                query.to_ms
            ],
            |row| row.get(0),
        )?)
    }
}

impl Drop for Snapshot {
    fn drop(&mut self) {
        if let Some(span) = self.read_span.as_mut() {
            span.begin_cleanup();
        }
        // The pinned native crate disconnects before clearing its interrupt
        // pointer. Serialize unregister with any watchdog tick before rollback
        // and connection destruction; never race interrupt with disconnect.
        self.registration.take();
        let _ = self.connection.execute_batch("ROLLBACK");
    }
}

fn fingerprint(payload: &[u8]) -> String {
    format!("{:x}", Sha256::digest(payload))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_limits_are_shared_by_snapshots_and_maintenance_connections() {
        let directory = tempfile::tempdir().unwrap();
        let spill = directory.path().join("spill 'quoted' 雪");
        let limits = crate::NativeLimits {
            memory_bytes: 64 * 1024 * 1024,
            max_temp_bytes: 512 * 1024 * 1024,
            threads: 1,
            temp_directory: Some(spill.clone()),
        };
        let engine = Engine::open_with_limits(":memory:", &limits).unwrap();
        let snapshot = engine.snapshot().unwrap();
        for connection in [
            &engine.connection,
            &snapshot.connection,
            &engine.schema_reader_connection().unwrap(),
        ] {
            let settings: (String, String, u16, String) = connection.query_row(
                "SELECT current_setting('memory_limit'), current_setting('max_temp_directory_size'),
                        current_setting('threads'), current_setting('temp_directory')",
                [], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            ).unwrap();
            assert_eq!(settings.0, "64.0 MiB");
            assert_eq!(settings.1, "512.0 MiB");
            assert_eq!(settings.2, 1);
            assert_eq!(settings.3, spill.to_str().unwrap());
        }
        // The same fixed external sort that exceeds a tiny spill allowance can complete
        // with bounded spill space, and does not change analytical visibility.
        assert_eq!(snapshot.test_resource_read(true).unwrap(), 128_000_000);
        assert_eq!(snapshot.commit_id(), "0");
    }

    #[test]
    fn snapshot_opening_errors_unregister_before_connection_cleanup() {
        use crate::read_control::{ReadControl, StopReason, Watchdog};
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("opening-error.duckdb");
        let watchdog = Watchdog::start(1).unwrap();
        let metrics = std::sync::Arc::new(crate::read_metrics::ReadMetrics::default());
        let old = ReadControl::new(std::time::Duration::from_secs(30));
        {
            let connection = Connection::open(&path).unwrap(); // No catalog yet.
            let registration =
                watchdog
                    .monitor
                    .register(0, old.clone(), connection.interrupt_handle());
            assert!(
                Snapshot::open_cancellable(connection, registration, Some(metrics.clone()))
                    .is_err()
            );
        }
        assert_eq!(metrics.snapshot()["activeSnapshots"], 0);
        assert_eq!(metrics.snapshot()["snapshotCleanup"]["count"], 1);
        // Reopening releases the first connection's file lock. Re-registering
        // the slot proves the constructor error did not leave an active read.
        let engine = Engine::open(&path).unwrap();
        let connection = engine.schema_reader_connection().unwrap();
        let control = ReadControl::new(std::time::Duration::from_secs(30));
        let registration = watchdog
            .monitor
            .register(0, control, connection.interrupt_handle());
        old.stop(StopReason::Cancelled);
        let snapshot =
            Snapshot::open_cancellable(connection, registration, Some(metrics.clone())).unwrap();
        assert_eq!(metrics.snapshot()["activeSnapshots"], 1);
        assert_eq!(snapshot.commit_id(), "0");
        drop(snapshot);
        assert_eq!(metrics.snapshot()["activeSnapshots"], 0);
        assert_eq!(metrics.snapshot()["snapshotLifetime"]["count"], 2);
        assert_eq!(metrics.snapshot()["snapshotCleanup"]["count"], 2);
    }

    #[test]
    fn forward_guard_failure_rolls_back_with_a_rejected_source_transaction() {
        let mut engine = Engine::open(":memory:").unwrap();
        let tenant = TenantContext::new("one").unwrap();
        let request = SchemaDeployment {
            request_id: "stage".into(),
            expected_version: "0".into(),
            schema: serde_json::json!({"version":1,"tables":{"events":{"kind":"immutable-events","events":{"visit":{"type":"object","fields":{}}}}}}),
        };
        engine.stage_schema(&tenant, &request).unwrap();
        let event = Event {
            event_id: "bad-for-candidate".into(),
            subject_id: "user".into(),
            event: "visit".into(),
            event_time_ms: 1,
            amount_micros: None,
            properties: serde_json::json!({"extra":true})
                .as_object()
                .unwrap()
                .clone(),
        };
        engine.fail_after_source = true;
        assert!(
            engine
                .ingest(&tenant, "write", std::slice::from_ref(&event))
                .is_err()
        );
        assert_eq!(
            engine.schema_stage(&tenant, "stage").unwrap().state,
            crate::StageState::Validating
        );
        assert_eq!(engine.snapshot().unwrap().commit_id(), "0");
        engine.fail_after_source = false;
        assert_eq!(
            engine.ingest(&tenant, "write", &[event]).unwrap().inserted,
            1
        );
        assert_eq!(
            engine.schema_stage(&tenant, "stage").unwrap().state,
            crate::StageState::Failed
        );
    }

    #[test]
    fn staged_activation_progress_receipt_and_catalog_roll_back_together() {
        let mut engine = Engine::open(":memory:").unwrap();
        let tenant = TenantContext::new("one").unwrap();
        let request = SchemaDeployment {
            request_id: "stage".into(),
            expected_version: "0".into(),
            schema: serde_json::json!({"version":1,"tables":{"events":{"kind":"immutable-events","events":{"visit":{"type":"object","fields":{}}}}}}),
        };
        engine.stage_schema(&tenant, &request).unwrap();
        let work = engine
            .next_schema_work(&(String::new(), String::new()))
            .unwrap()
            .unwrap();
        let result = crate::schema_reader::scan(&engine.schema_reader_connection().unwrap(), &work);
        let page = StagePage { work, result };
        engine.fail_after_schema = true;
        assert!(engine.apply_schema_page(&page).is_err());
        let job = engine.schema_stage(&tenant, "stage").unwrap();
        assert_eq!(job.state, crate::StageState::Validating);
        assert!(job.receipt.is_none());
        assert!(engine.schema_status(&tenant).unwrap().active.is_none());
        assert_eq!(engine.snapshot().unwrap().commit_id(), "0");
        engine.fail_after_schema = false;
        assert_eq!(
            engine.apply_schema_page(&page).unwrap().as_deref(),
            Some("1")
        );
        assert!(engine.apply_schema_page(&page).unwrap().is_none());
        assert_eq!(engine.snapshot().unwrap().commit_id(), "1");
    }

    #[test]
    fn failure_after_schema_writes_rolls_back_catalog_receipt_journal_and_commit() {
        let mut engine = Engine::open(":memory:").unwrap();
        let tenant = TenantContext::new("tenant").unwrap();
        let request = SchemaDeployment {
            request_id: "deploy".into(),
            expected_version: "0".into(),
            schema: serde_json::json!({"version":1,"tables":{"events":{"kind":"immutable-events","events":{"purchase":{"type":"object","fields":{}}}}}}),
        };
        engine.fail_after_schema = true;
        assert!(engine.deploy_schema(&tenant, &request).is_err());
        for table in ["schema_deployments", "schema_receipts", "change_journal"] {
            let count: i64 = engine
                .connection
                .query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
                    row.get(0)
                })
                .unwrap();
            assert_eq!(count, 0);
        }
        assert!(engine.schema_status(&tenant).unwrap().active.is_none());
        assert_eq!(engine.snapshot().unwrap().commit_id(), "0");
        engine.fail_after_schema = false;
        assert_eq!(
            engine.deploy_schema(&tenant, &request).unwrap().version,
            "1"
        );
        assert_eq!(engine.snapshot().unwrap().commit_id(), "1");
    }

    #[test]
    fn failure_after_source_rolls_back_all_durable_state() {
        let mut engine = Engine::open(":memory:").unwrap();
        let tenant = TenantContext::new("tenant").unwrap();
        let event = Event {
            event_id: "one".into(),
            subject_id: "user".into(),
            event: "purchase".into(),
            event_time_ms: 0,
            amount_micros: Some(42),
            properties: Default::default(),
        };
        engine.fail_after_source = true;
        assert!(
            engine
                .ingest(&tenant, "request", std::slice::from_ref(&event))
                .is_err()
        );
        for table in [
            "events",
            "minute_rollups",
            "receipts",
            "change_journal",
            "event_ingestion_commits",
        ] {
            let count: i64 = engine
                .connection
                .query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
                    row.get(0)
                })
                .unwrap();
            assert_eq!(count, 0, "{table} survived rollback");
        }
        assert_eq!(engine.snapshot().unwrap().commit_id(), "0");
        engine.fail_after_source = false;
        assert_eq!(
            engine
                .ingest(&tenant, "request", &[event])
                .unwrap()
                .commit_id,
            "1"
        );
    }
}
