//! Durable staged jobs. Only the mutation owner calls the write functions here.
use duckdb::{OptionalExt, Transaction, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::{
    AnalyticsError, Event, SchemaDeployment, TenantContext, model::validate_identifier,
    schema_catalog, schema_definition::SchemaDefinition,
};

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum StageState {
    Validating,
    Active,
    Failed,
    Cancelled,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StageReceipt {
    pub version: String,
    pub commit_id: String,
    pub schema_hash: String,
    /// Historical baseline rows checked; concurrent writes are checked separately.
    pub validated_events: String,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SchemaStage {
    pub request_id: String,
    pub state: StageState,
    pub baseline_commit: String,
    pub validated_events: String,
    pub validated_bytes: String,
    pub schema_hash: String,
    pub error_code: Option<String>,
    pub receipt: Option<StageReceipt>,
}

pub(crate) struct StageWork {
    pub tenant: String,
    pub id: String,
    pub after: String,
    pub baseline: i64,
    pub schema_json: String,
}
pub(crate) struct StageProgress {
    pub after: String,
    pub rows: i64,
    pub bytes: i64,
    pub done: bool,
}
pub(crate) struct StagePage {
    pub work: StageWork,
    /// Static, redacted failure code. No source values leave the reader.
    pub result: Result<StageProgress, &'static str>,
}

pub(crate) fn get(
    tx: &Transaction<'_>,
    tenant: &TenantContext,
    id: &str,
) -> Result<SchemaStage, AnalyticsError> {
    validate_identifier("staged deployment request ID", id)?;
    let row = tx.query_row(
        "SELECT state, baseline_commit, validated_events, validated_bytes, schema_hash, error_code, receipt_json
         FROM schema_stage_jobs WHERE tenant_id = ? AND request_id = ?", params![tenant.id(), id], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?, row.get::<_, i64>(2)?, row.get::<_, i64>(3)?,
                row.get::<_, String>(4)?, row.get::<_, Option<String>>(5)?, row.get::<_, Option<String>>(6)?))
        }).optional()?.ok_or(AnalyticsError::SchemaStageNotFound)?;
    let state = match row.0.as_str() {
        "validating" => StageState::Validating,
        "active" => StageState::Active,
        "failed" => StageState::Failed,
        "cancelled" => StageState::Cancelled,
        _ => {
            return Err(AnalyticsError::InvalidInput(
                "invalid staged deployment state".into(),
            ));
        }
    };
    Ok(SchemaStage {
        request_id: id.into(),
        state,
        baseline_commit: row.1.to_string(),
        validated_events: row.2.to_string(),
        validated_bytes: row.3.to_string(),
        schema_hash: row.4,
        error_code: row.5,
        receipt: row.6.map(|text| serde_json::from_str(&text)).transpose()?,
    })
}

pub(crate) fn start(
    tx: &Transaction<'_>,
    tenant: &TenantContext,
    request: &SchemaDeployment,
) -> Result<SchemaStage, AnalyticsError> {
    let expected = request.validate()?;
    let payload_hash = format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(&(expected, &request.schema))?)
    );
    let previous: Option<String> = tx
        .query_row(
            "SELECT payload_hash FROM schema_stage_jobs WHERE tenant_id = ? AND request_id = ?",
            params![tenant.id(), request.request_id],
            |row| row.get(0),
        )
        .optional()?;
    if let Some(previous) = previous {
        if previous != payload_hash {
            return Err(AnalyticsError::Conflict(
                "staged request ID was used with a different payload".into(),
            ));
        }
        return get(tx, tenant, &request.request_id);
    }
    let status = schema_catalog::status(tx, tenant)?;
    let current = status
        .active
        .as_ref()
        .map(|s| s.version.as_str())
        .unwrap_or("0");
    if current != request.expected_version {
        return Err(AnalyticsError::SchemaConflict(
            "active schema version changed".into(),
        ));
    }
    let pending: i64 = tx.query_row(
        "SELECT count(*) FROM schema_stage_jobs WHERE state = 'validating' AND tenant_id = ?",
        [tenant.id()],
        |row| row.get(0),
    )?;
    if pending != 0 {
        return Err(AnalyticsError::SchemaStageBusy);
    }
    let total: i64 = tx.query_row(
        "SELECT count(*) FROM schema_stage_jobs WHERE state = 'validating'",
        [],
        |row| row.get(0),
    )?;
    if total >= 16 {
        return Err(AnalyticsError::SchemaStageCapacity);
    }
    let json = serde_json::to_string(&request.schema)?;
    let schema_hash = format!("{:x}", Sha256::digest(json.as_bytes()));
    tx.execute("INSERT INTO schema_stage_jobs (tenant_id, request_id, payload_hash, expected_version, schema_json,
        schema_hash, baseline_commit, state) VALUES (?, ?, ?, ?, ?, ?, ?, 'validating')",
        params![tenant.id(), request.request_id, payload_hash, expected, json, schema_hash, status.fresh_through_commit.parse::<i64>().unwrap()])?;
    get(tx, tenant, &request.request_id)
}

pub(crate) fn cancel(
    tx: &Transaction<'_>,
    tenant: &TenantContext,
    id: &str,
) -> Result<SchemaStage, AnalyticsError> {
    get(tx, tenant, id)?;
    tx.execute(
        "UPDATE schema_stage_jobs SET state = 'cancelled', error_code = 'cancelled'
        WHERE tenant_id = ? AND request_id = ? AND state = 'validating'",
        params![tenant.id(), id],
    )?;
    get(tx, tenant, id)
}

/// Forward guard is committed WITH the accepted event batch. A candidate may
/// fail, but it never rejects a write that satisfies the active schema.
pub(crate) fn validate_incoming(
    tx: &Transaction<'_>,
    tenant: &TenantContext,
    events: &[Event],
) -> Result<(), AnalyticsError> {
    let pending: Option<(String, String)> = tx
        .query_row(
            "SELECT request_id, schema_json FROM schema_stage_jobs
        WHERE tenant_id = ? AND state = 'validating'",
            [tenant.id()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    if let Some((id, json)) = pending {
        let schema = SchemaDefinition::parse(&serde_json::from_str(&json)?)?;
        let mut budget = 1_000_000;
        let mut failure = None;
        for event in events {
            match schema.accepts(
                &event.event,
                &Value::Object(event.properties.clone()),
                &mut budget,
            ) {
                Ok(true) => {}
                Ok(false) => {
                    failure = Some("candidate_mismatch");
                    break;
                }
                Err(AnalyticsError::SchemaLimit(_)) => {
                    failure = Some("validation_budget");
                    break;
                }
                Err(error) => return Err(error),
            }
        }
        if let Some(code) = failure {
            fail(tx, tenant.id(), &id, code)?;
        }
    }
    Ok(())
}

fn fail(tx: &Transaction<'_>, tenant: &str, id: &str, code: &str) -> Result<(), AnalyticsError> {
    tx.execute(
        "UPDATE schema_stage_jobs SET state = 'failed', error_code = ?
        WHERE tenant_id = ? AND request_id = ? AND state = 'validating'",
        params![code, tenant, id],
    )?;
    Ok(())
}

pub(crate) fn next(
    tx: &Transaction<'_>,
    after: &(String, String),
) -> Result<Option<StageWork>, AnalyticsError> {
    let query = |wrap: bool| -> Result<Option<StageWork>, AnalyticsError> {
        Ok(tx.query_row("SELECT tenant_id, request_id, cursor_event_id, baseline_commit, schema_json FROM schema_stage_jobs
            WHERE state = 'validating' AND (? OR tenant_id > ? OR (tenant_id = ? AND request_id > ?))
            ORDER BY tenant_id, request_id LIMIT 1", params![wrap, after.0, after.0, after.1], |row| {
                Ok(StageWork { tenant: row.get(0)?, id: row.get(1)?, after: row.get(2)?, baseline: row.get(3)?, schema_json: row.get(4)? })
            }).optional()?)
    };
    match query(false)? {
        Some(work) => Ok(Some(work)),
        None => query(true),
    }
}

/// Cursor CAS ignores stale/cancelled page results. Activation shares the owner
/// transaction with the final version check and receipt/job/journal publication.
pub(crate) fn apply(
    tx: &Transaction<'_>,
    page: &StagePage,
) -> Result<Option<String>, AnalyticsError> {
    let current: Option<(String, String, i64)> = tx
        .query_row(
            "SELECT state, cursor_event_id, expected_version FROM schema_stage_jobs
        WHERE tenant_id = ? AND request_id = ?",
            params![page.work.tenant, page.work.id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?;
    let Some((state, cursor, expected)) = current else {
        return Ok(None);
    };
    if state != "validating" || cursor != page.work.after {
        return Ok(None);
    }
    let tenant = TenantContext::new(&page.work.tenant)?;
    let status = schema_catalog::status(tx, &tenant)?;
    if status
        .active
        .as_ref()
        .map(|s| s.version.as_str())
        .unwrap_or("0")
        != expected.to_string()
    {
        fail(tx, tenant.id(), &page.work.id, "schema_version_conflict")?;
        return Ok(None);
    }
    let progress = match &page.result {
        Ok(progress) => progress,
        Err(code) => {
            fail(tx, tenant.id(), &page.work.id, code)?;
            return Ok(None);
        }
    };
    tx.execute(
        "UPDATE schema_stage_jobs SET cursor_event_id = ?, validated_events = validated_events + ?,
        validated_bytes = validated_bytes + ? WHERE tenant_id = ? AND request_id = ?",
        params![
            progress.after,
            progress.rows,
            progress.bytes,
            tenant.id(),
            page.work.id
        ],
    )?;
    if !progress.done {
        return Ok(None);
    }
    let job = get(tx, &tenant, &page.work.id)?;
    let receipt = schema_catalog::publish(
        tx,
        &tenant,
        &serde_json::from_str(&page.work.schema_json)?,
        expected,
        job.validated_events.parse::<u64>().unwrap(),
    )?;
    let result = StageReceipt {
        version: receipt.version,
        commit_id: receipt.commit_id.clone(),
        schema_hash: receipt.schema_hash,
        validated_events: job.validated_events,
    };
    tx.execute("UPDATE schema_stage_jobs SET state = 'active', receipt_json = ? WHERE tenant_id = ? AND request_id = ?",
        params![serde_json::to_string(&result)?, tenant.id(), page.work.id])?;
    Ok(Some(receipt.commit_id))
}

pub(crate) fn reader_failed(tx: &Transaction<'_>) -> Result<(), AnalyticsError> {
    tx.execute("UPDATE schema_stage_jobs SET state = 'failed', error_code = 'reader_unavailable' WHERE state = 'validating'", [])?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Engine, schema_reader};
    use serde_json::json;

    fn tenant() -> TenantContext {
        TenantContext::new("one").unwrap()
    }
    fn candidate(id: &str, version: &str, validator: Value) -> SchemaDeployment {
        SchemaDeployment {
            request_id: id.into(),
            expected_version: version.into(),
            schema: json!({"version":1,"tables":{"events":{"kind":"immutable-events","events":{"visit":{"type":"object","fields":{"plan":validator}}}}}}),
        }
    }
    fn event(id: &str, plan: &str) -> Event {
        Event {
            event_id: id.into(),
            subject_id: "subject".into(),
            event: "visit".into(),
            event_time_ms: 1,
            amount_micros: None,
            properties: json!({"plan":plan}).as_object().unwrap().clone(),
        }
    }
    fn page(db: &mut Engine) -> StagePage {
        let work = db
            .next_schema_work(&(String::new(), String::new()))
            .unwrap()
            .unwrap();
        let result = schema_reader::scan(&db.schema_reader_connection().unwrap(), &work);
        StagePage { work, result }
    }
    fn finish(db: &mut Engine, id: &str) -> SchemaStage {
        for _ in 0..100 {
            let job = db.schema_stage(&tenant(), id).unwrap();
            if job.state != StageState::Validating {
                return job;
            }
            let page = page(db);
            db.apply_schema_page(&page).unwrap();
        }
        panic!("test job did not finish");
    }

    #[test]
    fn fixed_baseline_and_forward_guard_cover_inserts_behind_the_durable_cursor() {
        let mut db = Engine::open(":memory:").unwrap();
        let events: Vec<_> = (0..150)
            .map(|i| event(&format!("old-{i:04}"), "pro"))
            .collect();
        db.ingest(&tenant(), "old", &events).unwrap();
        let request = candidate("stage", "0", json!({"type":"Unicode string"}));
        let staged = db.stage_schema(&tenant(), &request).unwrap();
        assert_eq!(staged.baseline_commit, "1");
        let first = page(&mut db);
        assert!(!first.result.as_ref().unwrap().done);
        db.apply_schema_page(&first).unwrap();
        let count = db
            .schema_stage(&tenant(), "stage")
            .unwrap()
            .validated_events;
        db.apply_schema_page(&first).unwrap();
        assert_eq!(
            db.schema_stage(&tenant(), "stage")
                .unwrap()
                .validated_events,
            count
        );
        db.ingest(&tenant(), "new", &[event("aaa-behind-cursor", "pro")])
            .unwrap();
        let done = finish(&mut db, "stage");
        assert_eq!(done.state, StageState::Active);
        assert_eq!(done.validated_events, "150");
        assert_eq!(done.receipt.as_ref().unwrap().validated_events, "150");
        assert_eq!(done.receipt.unwrap().commit_id, "3");
        assert_eq!(
            db.stage_schema(&tenant(), &request).unwrap().state,
            StageState::Active
        );
        assert!(matches!(
            db.ingest(
                &tenant(),
                "bad",
                &[Event {
                    properties: Default::default(),
                    ..event("bad", "pro")
                }]
            ),
            Err(AnalyticsError::SchemaValidation(_))
        ));
    }

    #[test]
    fn a_candidate_failure_accepts_active_valid_writes_and_discards_a_completed_stale_page() {
        let mut db = Engine::open(":memory:").unwrap();
        db.deploy_schema(
            &tenant(),
            &candidate("active", "0", json!({"type":"Unicode string"})),
        )
        .unwrap();
        db.ingest(&tenant(), "old", &[event("old", "pro")]).unwrap();
        db.stage_schema(
            &tenant(),
            &candidate("stage", "1", json!({"type":"literal","value":"pro"})),
        )
        .unwrap();
        let held = page(&mut db);
        assert!(held.result.as_ref().unwrap().done);
        let accepted = db
            .ingest(&tenant(), "live", &[event("aaa-late", "free")])
            .unwrap();
        assert_eq!(accepted.inserted, 1);
        assert!(db.apply_schema_page(&held).unwrap().is_none());
        let failed = db.schema_stage(&tenant(), "stage").unwrap();
        assert_eq!(failed.state, StageState::Failed);
        assert_eq!(failed.error_code.as_deref(), Some("candidate_mismatch"));
        assert_eq!(
            db.schema_status(&tenant()).unwrap().active.unwrap().version,
            "1"
        );
        assert_eq!(db.snapshot().unwrap().commit_id(), accepted.commit_id);
    }

    #[test]
    fn cancellation_is_idempotent_and_never_reactivates_from_a_stale_result() {
        let mut db = Engine::open(":memory:").unwrap();
        let request = candidate("stage", "0", json!({"type":"Unicode string"}));
        db.stage_schema(&tenant(), &request).unwrap();
        let held = page(&mut db);
        assert_eq!(
            db.cancel_schema_stage(&tenant(), "stage").unwrap().state,
            StageState::Cancelled
        );
        db.apply_schema_page(&held).unwrap();
        assert_eq!(
            db.cancel_schema_stage(&tenant(), "stage").unwrap().state,
            StageState::Cancelled
        );
        assert_eq!(
            db.stage_schema(&tenant(), &request).unwrap().state,
            StageState::Cancelled
        );
        assert!(matches!(
            db.stage_schema(
                &tenant(),
                &candidate("stage", "0", json!({"type":"finite number"}))
            ),
            Err(AnalyticsError::Conflict(_))
        ));
        assert!(matches!(
            db.schema_stage(&TenantContext::new("other").unwrap(), "stage"),
            Err(AnalyticsError::SchemaStageNotFound)
        ));
        assert!(db.schema_status(&tenant()).unwrap().active.is_none());
        assert_eq!(db.snapshot().unwrap().commit_id(), "0");
    }

    #[test]
    fn incompatible_history_and_competing_publication_preserve_the_active_catalog() {
        let mut db = Engine::open(":memory:").unwrap();
        db.ingest(&tenant(), "old", &[event("old", "free")])
            .unwrap();
        db.stage_schema(
            &tenant(),
            &candidate("bad", "0", json!({"type":"literal","value":"pro"})),
        )
        .unwrap();
        assert_eq!(finish(&mut db, "bad").state, StageState::Failed);
        let request = candidate("stage", "0", json!({"type":"Unicode string"}));
        db.stage_schema(&tenant(), &request).unwrap();
        assert!(matches!(
            db.stage_schema(
                &tenant(),
                &candidate("another", "0", json!({"type":"Unicode string"}))
            ),
            Err(AnalyticsError::SchemaStageBusy)
        ));
        let held = page(&mut db);
        let receipt = db
            .deploy_schema(
                &tenant(),
                &candidate("direct", "0", json!({"type":"Unicode string"})),
            )
            .unwrap();
        assert!(db.apply_schema_page(&held).unwrap().is_none());
        assert_eq!(
            db.schema_stage(&tenant(), "stage")
                .unwrap()
                .error_code
                .as_deref(),
            Some("schema_version_conflict")
        );
        assert_eq!(db.snapshot().unwrap().commit_id(), receipt.commit_id);
    }

    #[test]
    fn checkpointed_jobs_resume_after_reopen_without_skipping_or_double_counting() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("resume.duckdb");
        let progress;
        {
            let mut db = Engine::open(&path).unwrap();
            let events: Vec<_> = (0..150)
                .map(|i| event(&format!("old-{i:04}"), "pro"))
                .collect();
            db.ingest(&tenant(), "old", &events).unwrap();
            db.stage_schema(
                &tenant(),
                &candidate("stage", "0", json!({"type":"Unicode string"})),
            )
            .unwrap();
            let held = page(&mut db);
            db.apply_schema_page(&held).unwrap();
            progress = db
                .schema_stage(&tenant(), "stage")
                .unwrap()
                .validated_events
                .parse::<usize>()
                .unwrap();
        }
        assert!(progress > 0 && progress <= 128);
        let mut db = Engine::open(path).unwrap();
        assert_eq!(
            db.schema_stage(&tenant(), "stage")
                .unwrap()
                .validated_events
                .parse::<usize>()
                .unwrap(),
            progress
        );
        let done = finish(&mut db, "stage");
        assert_eq!(done.validated_events, "150");
        assert_eq!(done.state, StageState::Active);
    }
}
