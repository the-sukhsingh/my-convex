use std::time::{Duration, Instant};

use duckdb::{OptionalExt, Transaction, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::{
    AnalyticsError, Event, TenantContext, model::validate_identifier,
    schema_definition::SchemaDefinition,
};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SchemaDeployment {
    pub request_id: String,
    /// 0 means there is no active schema. Decimal string preserves version precision.
    pub expected_version: String,
    pub schema: Value,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SchemaReceipt {
    pub version: String,
    pub commit_id: String,
    pub schema_hash: String,
    pub validated_events: u64,
    pub replayed: bool,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DeployedSchema {
    pub version: String,
    pub commit_id: String,
    pub schema_hash: String,
    pub schema: Value,
}
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SchemaStatus {
    pub fresh_through_commit: String,
    pub active: Option<DeployedSchema>,
}

impl SchemaDeployment {
    pub(crate) fn validate(&self) -> Result<i64, AnalyticsError> {
        validate_identifier("deployment request ID", &self.request_id)?;
        let version = self.expected_version.parse::<i64>().map_err(|_| {
            AnalyticsError::InvalidInput(
                "expectedVersion must be a canonical nonnegative int64 decimal string".into(),
            )
        })?;
        if version < 0 || version.to_string() != self.expected_version {
            return Err(AnalyticsError::InvalidInput(
                "expectedVersion must be a canonical nonnegative int64 decimal string".into(),
            ));
        }
        SchemaDefinition::parse(&self.schema)?;
        Ok(version)
    }
}

pub(crate) fn status(
    tx: &Transaction<'_>,
    tenant: &TenantContext,
) -> Result<SchemaStatus, AnalyticsError> {
    let head: i64 = tx.query_row(
        "SELECT commit_id FROM catalog WHERE singleton = true",
        [],
        |row| row.get(0),
    )?;
    let active = tx
        .query_row(
            "SELECT version, commit_id, schema_hash, schema_json FROM schema_deployments
         WHERE tenant_id = ? ORDER BY version DESC LIMIT 1",
            [tenant.id()],
            |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                ))
            },
        )
        .optional()?
        .map(
            |(version, commit, hash, json)| -> Result<_, AnalyticsError> {
                Ok(DeployedSchema {
                    version: version.to_string(),
                    commit_id: commit.to_string(),
                    schema_hash: hash,
                    schema: serde_json::from_str(&json)?,
                })
            },
        )
        .transpose()?;
    Ok(SchemaStatus {
        fresh_through_commit: head.to_string(),
        active,
    })
}

pub(crate) fn validate_events(
    tx: &Transaction<'_>,
    tenant: &TenantContext,
    events: &[Event],
) -> Result<(), AnalyticsError> {
    let json: Option<String> = tx.query_row(
        "SELECT schema_json FROM schema_deployments WHERE tenant_id = ? ORDER BY version DESC LIMIT 1",
        [tenant.id()], |row| row.get(0)).optional()?;
    if let Some(json) = json {
        let schema = SchemaDefinition::parse(&serde_json::from_str(&json)?)?;
        let mut budget = 1_000_000;
        for event in events {
            if !schema.accepts(
                &event.event,
                &Value::Object(event.properties.clone()),
                &mut budget,
            )? {
                return Err(AnalyticsError::SchemaValidation(
                    "event properties or event name do not match the active schema".into(),
                ));
            }
        }
    }
    Ok(())
}

pub(crate) fn deploy(
    tx: &Transaction<'_>,
    tenant: &TenantContext,
    request: &SchemaDeployment,
) -> Result<SchemaReceipt, AnalyticsError> {
    let expected = request.validate()?;
    let definition = SchemaDefinition::parse(&request.schema)?;
    let hash = |bytes: &[u8]| format!("{:x}", Sha256::digest(bytes));
    let payload_hash = hash(&serde_json::to_vec(&(expected, &request.schema))?);
    let previous = tx.query_row(
        "SELECT payload_hash, version, commit_id, schema_hash, validated_events FROM schema_receipts
         WHERE tenant_id = ? AND request_id = ?", params![tenant.id(), request.request_id], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?, row.get::<_, i64>(2)?, row.get::<_, String>(3)?, row.get::<_, u64>(4)?))
        }).optional()?;
    if let Some((previous_hash, version, commit, schema_hash, validated_events)) = previous {
        if previous_hash != payload_hash {
            return Err(AnalyticsError::Conflict(
                "deployment request ID was already committed with a different payload".into(),
            ));
        }
        return Ok(SchemaReceipt {
            version: version.to_string(),
            commit_id: commit.to_string(),
            schema_hash,
            validated_events,
            replayed: true,
        });
    }
    let current: i64 = tx.query_row(
        "SELECT coalesce(max(version), 0) FROM schema_deployments WHERE tenant_id = ?",
        [tenant.id()],
        |row| row.get(0),
    )?;
    if expected != current {
        return Err(AnalyticsError::SchemaConflict(
            "active schema version changed; fetch the current version before deploying".into(),
        ));
    }
    let validated_events = validate_existing(tx, tenant, &definition, ScanLimits::default())?;
    let receipt = publish(tx, tenant, &request.schema, expected, validated_events)?;
    tx.execute(
        "INSERT INTO schema_receipts VALUES (?, ?, ?, ?, ?, ?, ?)",
        params![
            tenant.id(),
            request.request_id,
            payload_hash,
            receipt.version.parse::<i64>().unwrap(),
            receipt.commit_id.parse::<i64>().unwrap(),
            receipt.schema_hash,
            validated_events
        ],
    )?;
    Ok(receipt)
}

pub(crate) fn publish(
    tx: &Transaction<'_>,
    tenant: &TenantContext,
    schema: &Value,
    expected: i64,
    validated_events: u64,
) -> Result<SchemaReceipt, AnalyticsError> {
    let version = expected
        .checked_add(1)
        .ok_or_else(|| AnalyticsError::SchemaLimit("schema version exhausted".into()))?;
    let json = serde_json::to_string(schema)?;
    let hash = |bytes: &[u8]| format!("{:x}", Sha256::digest(bytes));
    let schema_hash = hash(json.as_bytes());
    tx.execute(
        "UPDATE catalog SET commit_id = commit_id + 1 WHERE singleton = true",
        [],
    )?;
    let commit: i64 = tx.query_row(
        "SELECT commit_id FROM catalog WHERE singleton = true",
        [],
        |row| row.get(0),
    )?;
    tx.execute(
        "INSERT INTO schema_deployments VALUES (?, ?, ?, ?, ?)",
        params![tenant.id(), version, json, schema_hash, commit],
    )?;
    tx.execute("INSERT INTO change_journal (commit_id, tenant_id, min_event_time_ms, max_event_time_ms, inserted, kind)
        VALUES (?, ?, 0, 253402300799999, 0, 'schema')", params![commit, tenant.id()])?;
    Ok(SchemaReceipt {
        version: version.to_string(),
        commit_id: commit.to_string(),
        schema_hash,
        validated_events,
        replayed: false,
    })
}

struct ScanLimits {
    rows: u64,
    bytes: usize,
    time: Duration,
    work: usize,
}
impl Default for ScanLimits {
    fn default() -> Self {
        Self {
            rows: 100_000,
            bytes: 64 * 1_048_576,
            time: Duration::from_secs(5),
            work: 2_000_000,
        }
    }
}
fn validate_existing(
    tx: &Transaction<'_>,
    tenant: &TenantContext,
    schema: &SchemaDefinition,
    limits: ScanLimits,
) -> Result<u64, AnalyticsError> {
    let started = Instant::now();
    let mut after = String::new();
    let (mut count, mut bytes, mut work) = (0, 0, limits.work);
    loop {
        // Keyset pages bound native result materialization; no unbounded collect.
        let mut statement = tx.prepare(
            "SELECT event_id, event_name, properties_json FROM events
            WHERE tenant_id = ? AND event_id > ? ORDER BY event_id LIMIT 64",
        )?;
        let mut rows = statement.query(params![tenant.id(), after])?;
        let mut found = false;
        while let Some(row) = rows.next()? {
            found = true;
            let name: String = row.get(1)?;
            let properties: String = row.get(2)?;
            count += 1;
            bytes += properties.len();
            if count > limits.rows || bytes > limits.bytes || started.elapsed() > limits.time {
                return Err(AnalyticsError::SchemaLimit("existing-data validation exceeded the synchronous scan limit; active schema is unchanged".into()));
            }
            if !schema.accepts(&name, &serde_json::from_str(&properties)?, &mut work)? {
                return Err(AnalyticsError::SchemaIncompatible(
                    "stored events are incompatible with the candidate schema".into(),
                ));
            }
            after = row.get(0)?;
        }
        if started.elapsed() > limits.time {
            return Err(AnalyticsError::SchemaLimit(
                "existing-data validation exceeded its time budget".into(),
            ));
        }
        if !found {
            return Ok(count);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn synchronous_scan_limits_fail_closed_without_consuming_a_commit() {
        let mut connection = duckdb::Connection::open_in_memory().unwrap();
        connection
            .execute_batch(include_str!("schema.sql"))
            .unwrap();
        connection
            .execute_batch(include_str!("schema_v2.sql"))
            .unwrap();
        connection.execute_batch("INSERT INTO events (tenant_id, event_id, subject_id, event_name, event_time_ms, properties_json, payload_hash)
            VALUES ('one','fixture','subject','purchase',0,'{}','fixture');").unwrap();
        let schema = SchemaDefinition::parse(&json!({"version":1,"tables":{"events":{"kind":"immutable-events","events":{"purchase":{"type":"object","fields":{}}}}}})).unwrap();
        let tenant = TenantContext::new("one").unwrap();
        let tx = connection.transaction().unwrap();
        for limits in [
            ScanLimits {
                rows: 0,
                ..ScanLimits::default()
            },
            ScanLimits {
                bytes: 0,
                ..ScanLimits::default()
            },
            ScanLimits {
                time: Duration::ZERO,
                ..ScanLimits::default()
            },
            ScanLimits {
                work: 0,
                ..ScanLimits::default()
            },
        ] {
            assert!(matches!(
                validate_existing(&tx, &tenant, &schema, limits),
                Err(AnalyticsError::SchemaLimit(_))
            ));
        }
        let state = status(&tx, &tenant).unwrap();
        assert!(state.active.is_none());
        assert_eq!(state.fresh_through_commit, "0");
    }
}
