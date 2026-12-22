UPDATE processes SET status = 'done' WHERE status = 'auto_done';

DROP INDEX IF EXISTS processes_stale_idx;

ALTER TABLE processes DROP COLUMN IF EXISTS updated_at;

ALTER TABLE processes DROP CONSTRAINT processes_status_check;

ALTER TABLE processes
    ADD CONSTRAINT processes_status_check
    CHECK (status IN ('pending', 'in_progress', 'done', 'error'));
