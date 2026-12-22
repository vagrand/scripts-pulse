UPDATE labels
SET name = name || ':' || value,
    value = NULL
WHERE value IS NOT NULL AND name IN ('company', 'company-process');

ALTER INDEX process_labels_pkey RENAME TO process_tags_pkey;
ALTER TABLE process_labels RENAME COLUMN label_id TO tag_id;
ALTER TABLE process_labels RENAME TO process_tags;

DROP INDEX labels_name_value_uidx;
ALTER TABLE labels DROP COLUMN value;
ALTER TABLE labels RENAME TO tags;
ALTER TABLE tags ADD CONSTRAINT tags_name_key UNIQUE (name);
