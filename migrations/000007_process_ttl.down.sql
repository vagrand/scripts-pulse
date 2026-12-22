DROP INDEX IF EXISTS processes_ttl_idx;
ALTER TABLE processes DROP COLUMN IF EXISTS ttl_seconds;
