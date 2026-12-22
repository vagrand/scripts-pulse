ALTER TABLE processes
    ADD COLUMN ttl_seconds BIGINT
    CONSTRAINT processes_ttl_seconds_check CHECK (ttl_seconds IS NULL OR ttl_seconds >= 60);

CREATE INDEX processes_ttl_idx
    ON processes (ttl_seconds)
    WHERE ttl_seconds IS NOT NULL;
