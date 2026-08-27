CREATE TYPE keyword_type AS ENUM ('primary', 'exclude', 'context_keyword', 'context_word');

CREATE TABLE IF NOT EXISTS pipeline_keywords (
    id          UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    pipeline_id UUID         NOT NULL REFERENCES pipelines(id) ON DELETE CASCADE,
    keyword     TEXT         NOT NULL,
    type        keyword_type NOT NULL,
    created_at  TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_pipeline_keywords_pipeline_id ON pipeline_keywords(pipeline_id);

CREATE TABLE IF NOT EXISTS pipeline_languages (
    pipeline_id UUID NOT NULL REFERENCES pipelines(id) ON DELETE CASCADE,
    language    TEXT NOT NULL,
    PRIMARY KEY (pipeline_id, language)
);

CREATE TABLE IF NOT EXISTS pipeline_blocked_dids (
    pipeline_id UUID NOT NULL REFERENCES pipelines(id) ON DELETE CASCADE,
    did         TEXT NOT NULL,
    PRIMARY KEY (pipeline_id, did)
);
