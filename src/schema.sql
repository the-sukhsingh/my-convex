CREATE TABLE IF NOT EXISTS catalog (
    singleton BOOLEAN PRIMARY KEY CHECK (singleton),
    schema_version INTEGER NOT NULL,
    commit_id BIGINT NOT NULL
);
INSERT INTO catalog VALUES (true, 1, 0) ON CONFLICT DO NOTHING;

CREATE TABLE IF NOT EXISTS events (
    tenant_id VARCHAR NOT NULL,
    event_id VARCHAR NOT NULL,
    subject_id VARCHAR NOT NULL,
    event_name VARCHAR NOT NULL,
    event_time_ms BIGINT NOT NULL,
    amount_micros BIGINT,
    properties_json VARCHAR NOT NULL,
    payload_hash VARCHAR NOT NULL,
    ingested_at TIMESTAMP NOT NULL DEFAULT current_timestamp,
    PRIMARY KEY (tenant_id, event_id)
);

CREATE TABLE IF NOT EXISTS minute_rollups (
    tenant_id VARCHAR NOT NULL,
    bucket_start_ms BIGINT NOT NULL,
    event_name VARCHAR NOT NULL,
    event_count BIGINT NOT NULL,
    amount_micros HUGEINT NOT NULL,
    PRIMARY KEY (tenant_id, bucket_start_ms, event_name)
);

CREATE TABLE IF NOT EXISTS receipts (
    tenant_id VARCHAR NOT NULL,
    request_id VARCHAR NOT NULL,
    payload_hash VARCHAR NOT NULL,
    commit_id BIGINT NOT NULL,
    inserted INTEGER NOT NULL,
    duplicates INTEGER NOT NULL,
    PRIMARY KEY (tenant_id, request_id)
);

CREATE TABLE IF NOT EXISTS change_journal (
    commit_id BIGINT PRIMARY KEY,
    tenant_id VARCHAR NOT NULL,
    min_event_time_ms BIGINT NOT NULL,
    max_event_time_ms BIGINT NOT NULL,
    inserted INTEGER NOT NULL
);
