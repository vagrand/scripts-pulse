CREATE TABLE api_tokens (
    id BIGSERIAL PRIMARY KEY,
    scope VARCHAR(16) NOT NULL CHECK (scope IN ('ingest', 'read')),
    token_hash CHAR(64) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    revoked_at TIMESTAMPTZ
);

CREATE UNIQUE INDEX api_tokens_one_live_per_scope
    ON api_tokens (scope)
    WHERE revoked_at IS NULL;
