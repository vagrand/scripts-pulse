ALTER TABLE processes DROP CONSTRAINT processes_status_check;

ALTER TABLE processes
    ADD CONSTRAINT processes_status_check
    CHECK (status IN ('pending', 'in_progress', 'done', 'error', 'auto_done'));

ALTER TABLE processes
    ADD COLUMN updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW();

UPDATE processes
SET updated_at = to_timestamp(start_ts);

CREATE INDEX processes_stale_idx
    ON processes (updated_at)
    WHERE status = 'in_progress';
