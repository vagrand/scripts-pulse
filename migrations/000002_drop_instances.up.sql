ALTER TABLE processes DROP CONSTRAINT processes_parent_same_instance_fk;
ALTER TABLE processes DROP CONSTRAINT processes_instance_id_process_id_key;
ALTER TABLE processes DROP CONSTRAINT processes_id_instance_id_key;
ALTER TABLE processes DROP CONSTRAINT processes_instance_id_fkey;
DROP INDEX processes_instance_idx;

DROP INDEX api_tokens_one_live_per_scope;
ALTER TABLE api_tokens DROP CONSTRAINT api_tokens_instance_id_fkey;

ALTER TABLE ws_tickets DROP CONSTRAINT ws_tickets_instance_id_fkey;

ALTER TABLE tags DROP CONSTRAINT tags_instance_id_name_key;
ALTER TABLE tags DROP CONSTRAINT tags_instance_id_fkey;

DROP INDEX process_events_event_id_uidx;
DROP INDEX process_events_process_idx;
ALTER TABLE process_events DROP CONSTRAINT process_events_instance_id_fkey;

ALTER TABLE api_tokens DROP COLUMN instance_id;
ALTER TABLE ws_tickets DROP COLUMN instance_id;
ALTER TABLE processes DROP COLUMN instance_id;
ALTER TABLE tags DROP COLUMN instance_id;
ALTER TABLE process_events DROP COLUMN instance_id;

DROP TABLE instances;

ALTER TABLE processes ADD CONSTRAINT processes_process_id_key UNIQUE (process_id);
ALTER TABLE processes
    ADD CONSTRAINT processes_parent_fk
    FOREIGN KEY (parent_id) REFERENCES processes (id) ON DELETE CASCADE;

CREATE UNIQUE INDEX api_tokens_one_live_per_scope
    ON api_tokens (scope)
    WHERE revoked_at IS NULL;

ALTER TABLE tags ADD CONSTRAINT tags_name_key UNIQUE (name);

CREATE UNIQUE INDEX process_events_event_id_uidx
    ON process_events (event_id)
    WHERE event_id IS NOT NULL;

CREATE INDEX process_events_process_idx
    ON process_events (process_id, received_at DESC);
