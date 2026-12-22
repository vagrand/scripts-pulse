ALTER TABLE processes DROP CONSTRAINT processes_parent_fk;
ALTER TABLE processes DROP CONSTRAINT processes_process_id_key;
ALTER TABLE tags DROP CONSTRAINT tags_name_key;
DROP INDEX api_tokens_one_live_per_scope;
DROP INDEX process_events_event_id_uidx;
DROP INDEX process_events_process_idx;

CREATE TABLE instances (
    id BIGSERIAL PRIMARY KEY,
    code UUID NOT NULL UNIQUE,
    name VARCHAR(255) NOT NULL,
    deleted_at TIMESTAMPTZ
);

ALTER TABLE api_tokens ADD COLUMN instance_id BIGINT;
ALTER TABLE ws_tickets ADD COLUMN instance_id BIGINT;
ALTER TABLE processes ADD COLUMN instance_id BIGINT;
ALTER TABLE tags ADD COLUMN instance_id BIGINT;
ALTER TABLE process_events ADD COLUMN instance_id BIGINT;

INSERT INTO instances (code, name)
SELECT '00000000-0000-0000-0000-000000000001', 'restored'
WHERE EXISTS (SELECT 1 FROM api_tokens)
   OR EXISTS (SELECT 1 FROM ws_tickets)
   OR EXISTS (SELECT 1 FROM processes)
   OR EXISTS (SELECT 1 FROM tags)
   OR EXISTS (SELECT 1 FROM process_events);

UPDATE api_tokens SET instance_id = (SELECT id FROM instances ORDER BY id LIMIT 1) WHERE instance_id IS NULL;
UPDATE ws_tickets SET instance_id = (SELECT id FROM instances ORDER BY id LIMIT 1) WHERE instance_id IS NULL;
UPDATE processes SET instance_id = (SELECT id FROM instances ORDER BY id LIMIT 1) WHERE instance_id IS NULL;
UPDATE tags SET instance_id = (SELECT id FROM instances ORDER BY id LIMIT 1) WHERE instance_id IS NULL;
UPDATE process_events SET instance_id = (SELECT id FROM instances ORDER BY id LIMIT 1) WHERE instance_id IS NULL;

ALTER TABLE api_tokens ALTER COLUMN instance_id SET NOT NULL;
ALTER TABLE ws_tickets ALTER COLUMN instance_id SET NOT NULL;
ALTER TABLE processes ALTER COLUMN instance_id SET NOT NULL;
ALTER TABLE tags ALTER COLUMN instance_id SET NOT NULL;
ALTER TABLE process_events ALTER COLUMN instance_id SET NOT NULL;

ALTER TABLE api_tokens
    ADD CONSTRAINT api_tokens_instance_id_fkey
    FOREIGN KEY (instance_id) REFERENCES instances (id) ON DELETE CASCADE;
ALTER TABLE ws_tickets
    ADD CONSTRAINT ws_tickets_instance_id_fkey
    FOREIGN KEY (instance_id) REFERENCES instances (id) ON DELETE CASCADE;
ALTER TABLE processes
    ADD CONSTRAINT processes_instance_id_fkey
    FOREIGN KEY (instance_id) REFERENCES instances (id) ON DELETE CASCADE;
ALTER TABLE tags
    ADD CONSTRAINT tags_instance_id_fkey
    FOREIGN KEY (instance_id) REFERENCES instances (id) ON DELETE CASCADE;
ALTER TABLE process_events
    ADD CONSTRAINT process_events_instance_id_fkey
    FOREIGN KEY (instance_id) REFERENCES instances (id) ON DELETE CASCADE;

CREATE UNIQUE INDEX api_tokens_one_live_per_scope
    ON api_tokens (instance_id, scope)
    WHERE revoked_at IS NULL;

ALTER TABLE processes ADD CONSTRAINT processes_instance_id_process_id_key UNIQUE (instance_id, process_id);
ALTER TABLE processes ADD CONSTRAINT processes_id_instance_id_key UNIQUE (id, instance_id);
ALTER TABLE processes
    ADD CONSTRAINT processes_parent_same_instance_fk
    FOREIGN KEY (parent_id, instance_id)
    REFERENCES processes (id, instance_id)
    ON DELETE CASCADE;
CREATE INDEX processes_instance_idx ON processes (instance_id);

ALTER TABLE tags ADD CONSTRAINT tags_instance_id_name_key UNIQUE (instance_id, name);

CREATE UNIQUE INDEX process_events_event_id_uidx
    ON process_events (instance_id, event_id)
    WHERE event_id IS NOT NULL;
CREATE INDEX process_events_process_idx
    ON process_events (instance_id, process_id, received_at DESC);
