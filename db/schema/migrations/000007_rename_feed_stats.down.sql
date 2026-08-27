ALTER TABLE pipeline_stats DROP COLUMN IF EXISTS pipeline_id;
ALTER TABLE pipeline_stats RENAME TO feed_stats;
