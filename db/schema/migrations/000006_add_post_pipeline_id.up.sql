ALTER TABLE post
    ADD COLUMN pipeline_id UUID REFERENCES pipelines(id) ON DELETE CASCADE;

CREATE INDEX IF NOT EXISTS idx_post_pipeline_cursor ON post (pipeline_id, indexed_at DESC, cid DESC);
