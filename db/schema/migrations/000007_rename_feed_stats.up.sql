ALTER TABLE feed_stats RENAME TO pipeline_stats;

ALTER TABLE pipeline_stats
    ADD COLUMN pipeline_id UUID REFERENCES pipelines(id) ON DELETE CASCADE;
