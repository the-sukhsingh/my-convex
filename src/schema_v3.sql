-- Absent markers mean legacy commit 0. Keep markers in a companion table:
-- ALTERing events rebinds its current_timestamp default during DuckDB 1.4 WAL
-- recovery and can fail before the default database has been initialized.
CREATE TABLE event_ingestion_commits (
    tenant_id VARCHAR NOT NULL,
    event_id VARCHAR NOT NULL,
    commit_id BIGINT NOT NULL,
    PRIMARY KEY (tenant_id, event_id)
);

CREATE TABLE schema_stage_jobs (
    tenant_id VARCHAR NOT NULL,
    request_id VARCHAR NOT NULL,
    payload_hash VARCHAR NOT NULL,
    expected_version BIGINT NOT NULL,
    schema_json VARCHAR NOT NULL,
    schema_hash VARCHAR NOT NULL,
    baseline_commit BIGINT NOT NULL,
    cursor_event_id VARCHAR NOT NULL DEFAULT '',
    validated_events BIGINT NOT NULL DEFAULT 0,
    validated_bytes BIGINT NOT NULL DEFAULT 0,
    state VARCHAR NOT NULL,
    error_code VARCHAR,
    receipt_json VARCHAR,
    PRIMARY KEY (tenant_id, request_id)
);
UPDATE catalog SET schema_version = 3 WHERE singleton = true;
