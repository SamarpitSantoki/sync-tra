-- Finds history older than 12 months without reading the whole table.
CREATE INDEX change_log_created_at ON change_log (created_at);
