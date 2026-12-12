use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

pub(crate) const MINUTE_MS: i64 = 60_000;
pub(crate) const MAX_TIMESTAMP_MS: i64 = 253_402_300_799_999;
pub(crate) const MAX_BATCH_ROWS: usize = 10_000;
pub(crate) const MAX_BATCH_BYTES: usize = 1_048_576;
pub(crate) const MAX_RESULT_ROWS: usize = 10_000;

#[derive(Debug, thiserror::Error)]
pub enum AnalyticsError {
    #[error("invalid input: {0}")]
    InvalidInput(String),
    #[error("idempotency conflict: {0}")]
    Conflict(String),
    #[error("schema validation failed: {0}")]
    SchemaValidation(String),
    #[error("schema is incompatible: {0}")]
    SchemaIncompatible(String),
    #[error("schema version conflict: {0}")]
    SchemaConflict(String),
    #[error("schema validation limit: {0}")]
    SchemaLimit(String),
    #[error("a staged schema is already validating for this tenant")]
    SchemaStageBusy,
    #[error("staged schema capacity exhausted or reader unavailable")]
    SchemaStageCapacity,
    #[error("staged schema not found")]
    SchemaStageNotFound,
    #[error(transparent)]
    Storage(#[from] duckdb::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
}

/// Constructed by the trusted host, not from an event's properties. Authentication
/// belongs to the future transport layer; this type enforces scope, not identity.
#[derive(Clone, Debug)]
pub struct TenantContext(String);

impl TenantContext {
    pub fn new(id: impl Into<String>) -> Result<Self, AnalyticsError> {
        let id = id.into();
        validate_identifier("tenant ID", &id)?;
        Ok(Self(id))
    }

    pub fn id(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Event {
    pub event_id: String,
    pub subject_id: String,
    pub event: String,
    pub event_time_ms: i64,
    /// Decimal strings on the JSON boundary preserve all signed 64-bit values.
    #[serde(default, with = "optional_i64_string")]
    pub amount_micros: Option<i64>,
    #[serde(default)]
    pub properties: Map<String, Value>,
}

impl Event {
    pub(crate) fn validate(&self) -> Result<(), AnalyticsError> {
        validate_identifier("event ID", &self.event_id)?;
        validate_identifier("subject ID", &self.subject_id)?;
        validate_identifier("event name", &self.event)?;
        if !(0..=MAX_TIMESTAMP_MS).contains(&self.event_time_ms) {
            return Err(AnalyticsError::InvalidInput(
                "eventTimeMs is outside the supported UTC range".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TimeseriesQuery {
    pub from_ms: i64,
    pub to_ms: i64,
    #[serde(default)]
    pub event: Option<String>,
}

impl TimeseriesQuery {
    pub(crate) fn validate(&self) -> Result<(), AnalyticsError> {
        if self.from_ms < 0
            || self.to_ms > MAX_TIMESTAMP_MS + 1
            || self.from_ms >= self.to_ms
            || self.to_ms - self.from_ms > 31 * 24 * 60 * MINUTE_MS
            || self.from_ms % MINUTE_MS != 0
            || self.to_ms % MINUTE_MS != 0
        {
            return Err(AnalyticsError::InvalidInput(
                "range must be nonempty, minute-aligned, within the supported UTC range, and at most 31 days".into(),
            ));
        }
        if let Some(event) = &self.event {
            validate_identifier("event name", event)?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct IngestReceipt {
    pub commit_id: String,
    pub inserted: u32,
    pub duplicates: u32,
    pub replayed: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TimeseriesRow {
    pub bucket_start_ms: i64,
    pub event: String,
    pub count: String,
    pub total_amount_micros: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct QueryResult {
    pub fresh_through_commit: String,
    pub rows: Vec<TimeseriesRow>,
}

pub(crate) fn validate_identifier(label: &str, value: &str) -> Result<(), AnalyticsError> {
    if value.trim().is_empty() || value.len() > 256 || value.chars().any(char::is_control) {
        return Err(AnalyticsError::InvalidInput(format!(
            "{label} must contain 1–256 UTF-8 bytes and no control characters"
        )));
    }
    Ok(())
}

/// Validate before queue admission, and bound serialization itself rather than
/// allocating an arbitrarily large temporary payload before checking its size.
pub(crate) fn encode_batch(events: &[Event]) -> Result<Vec<u8>, AnalyticsError> {
    if events.is_empty() || events.len() > MAX_BATCH_ROWS {
        return Err(AnalyticsError::InvalidInput(format!(
            "batch must contain 1–{MAX_BATCH_ROWS} events"
        )));
    }
    for event in events {
        event.validate()?;
    }
    struct CappedBuffer {
        bytes: Vec<u8>,
        exceeded: bool,
    }
    impl std::io::Write for CappedBuffer {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            if bytes.len() > MAX_BATCH_BYTES - self.bytes.len() {
                self.exceeded = true;
                return Err(std::io::Error::other("batch byte limit"));
            }
            self.bytes.extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut buffer = CappedBuffer {
        bytes: Vec::new(),
        exceeded: false,
    };
    if let Err(error) = serde_json::to_writer(&mut buffer, events) {
        return Err(if buffer.exceeded {
            AnalyticsError::InvalidInput(format!(
                "serialized batch exceeds {MAX_BATCH_BYTES} bytes"
            ))
        } else {
            AnalyticsError::Json(error)
        });
    }
    Ok(buffer.bytes)
}

mod optional_i64_string {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub fn serialize<S: Serializer>(value: &Option<i64>, serializer: S) -> Result<S::Ok, S::Error> {
        value.map(|number| number.to_string()).serialize(serializer)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<i64>, D::Error> {
        Option::<String>::deserialize(deserializer)?
            .map(|value| value.parse::<i64>().map_err(serde::de::Error::custom))
            .transpose()
    }
}
