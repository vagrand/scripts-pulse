ALTER TABLE tags RENAME TO labels;
ALTER TABLE labels DROP CONSTRAINT tags_name_key;
ALTER TABLE labels ADD COLUMN value VARCHAR(255);
CREATE UNIQUE INDEX labels_name_value_uidx ON labels (name, COALESCE(value, ''));

ALTER TABLE process_tags RENAME TO process_labels;
ALTER TABLE process_labels RENAME COLUMN tag_id TO label_id;
ALTER INDEX process_tags_pkey RENAME TO process_labels_pkey;

UPDATE labels
SET name = split_part(name, ':', 1),
    value = substr(name, length(split_part(name, ':', 1)) + 2)
WHERE name LIKE 'company:%' OR name LIKE 'company-process:%';
