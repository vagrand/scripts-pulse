CREATE TABLE instances (
    id BIGSERIAL PRIMARY KEY,
    code UUID NOT NULL UNIQUE,
    name VARCHAR(255) NOT NULL,
    deleted_at TIMESTAMPTZ
);

CREATE TABLE api_tokens (
    id BIGSERIAL PRIMARY KEY,
    instance_id BIGINT NOT NULL REFERENCES instances (id) ON DELETE CASCADE,
    scope VARCHAR(16) NOT NULL CHECK (scope IN ('ingest', 'read')),
    token_hash CHAR(64) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    revoked_at TIMESTAMPTZ
);

CREATE UNIQUE INDEX api_tokens_one_live_per_scope
    ON api_tokens (instance_id, scope)
    WHERE revoked_at IS NULL;

CREATE TABLE ws_tickets (
    id BIGSERIAL PRIMARY KEY,
    token_hash CHAR(64) NOT NULL UNIQUE,
    instance_id BIGINT NOT NULL REFERENCES instances (id) ON DELETE CASCADE,
    process_id VARCHAR(36),
    expires_at TIMESTAMPTZ NOT NULL,
    used_at TIMESTAMPTZ
);

CREATE TABLE processes (
    id BIGSERIAL PRIMARY KEY,
    instance_id BIGINT NOT NULL REFERENCES instances (id) ON DELETE CASCADE,
    parent_id BIGINT,
    process_id VARCHAR(36) NOT NULL,
    status VARCHAR(32) NOT NULL CHECK (status IN ('pending', 'in_progress', 'done', 'error')),
    title VARCHAR(1024) NOT NULL,
    action_title VARCHAR(1024) NOT NULL DEFAULT '',
    error_message VARCHAR(1024),
    start_ts BIGINT NOT NULL,
    end_ts BIGINT,
    progress DOUBLE PRECISION NOT NULL DEFAULT 0,
    counters JSONB NOT NULL DEFAULT '{}'::jsonb,
    UNIQUE (instance_id, process_id),
    UNIQUE (id, instance_id)
);

ALTER TABLE processes
    ADD CONSTRAINT processes_parent_same_instance_fk
    FOREIGN KEY (parent_id, instance_id)
    REFERENCES processes (id, instance_id)
    ON DELETE CASCADE;

CREATE INDEX processes_parent_idx ON processes (parent_id);
CREATE INDEX processes_instance_idx ON processes (instance_id);

CREATE TABLE tags (
    id BIGSERIAL PRIMARY KEY,
    instance_id BIGINT NOT NULL REFERENCES instances (id) ON DELETE CASCADE,
    name VARCHAR(255) NOT NULL,
    UNIQUE (instance_id, name)
);

CREATE TABLE process_tags (
    process_id BIGINT NOT NULL REFERENCES processes (id) ON DELETE CASCADE,
    tag_id BIGINT NOT NULL REFERENCES tags (id) ON DELETE CASCADE,
    PRIMARY KEY (process_id, tag_id)
);

CREATE TABLE process_events (
    id BIGSERIAL PRIMARY KEY,
    instance_id BIGINT NOT NULL REFERENCES instances (id) ON DELETE CASCADE,
    process_id VARCHAR(36) NOT NULL,
    event_id VARCHAR(36),
    source_event_id VARCHAR(36),
    received_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    status VARCHAR(32) NOT NULL,
    progress DOUBLE PRECISION NOT NULL,
    error_message VARCHAR(1024),
    snapshot JSONB NOT NULL DEFAULT '{}'::jsonb
);

CREATE UNIQUE INDEX process_events_event_id_uidx
    ON process_events (instance_id, event_id)
    WHERE event_id IS NOT NULL;

CREATE INDEX process_events_received_at_idx ON process_events (received_at);
CREATE INDEX process_events_process_idx ON process_events (instance_id, process_id, received_at DESC);
