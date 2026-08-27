DROP INDEX IF EXISTS idx_post_pipeline_cursor;
ALTER TABLE post DROP COLUMN IF EXISTS pipeline_id;
