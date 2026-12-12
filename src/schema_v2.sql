-- Atomic, additive migration from physical catalog format 1.
ALTER TABLE change_journal ADD COLUMN kind VARCHAR DEFAULT 'events';

CREATE TABLE schema_deployments (
    tenant_id VARCHAR NOT NULL,
    version BIGINT NOT NULL,
    schema_json VARCHAR NOT NULL,
    schema_hash VARCHAR NOT NULL,
    commit_id BIGINT NOT NULL,
    PRIMARY KEY (tenant_id, version)
);
CREATE TABLE schema_receipts (
    tenant_id VARCHAR NOT NULL,
    request_id VARCHAR NOT NULL,
    payload_hash VARCHAR NOT NULL,
    version BIGINT NOT NULL,
    commit_id BIGINT NOT NULL,
    schema_hash VARCHAR NOT NULL,
    validated_events BIGINT NOT NULL,
    PRIMARY KEY (tenant_id, request_id)
);
UPDATE catalog SET schema_version = 2 WHERE singleton = true;
