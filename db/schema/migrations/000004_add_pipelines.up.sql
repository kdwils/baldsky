CREATE TABLE IF NOT EXISTS pipelines (
    id               UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id          UUID        NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    short_name       TEXT        NOT NULL,
    display_name     TEXT        NOT NULL,
    description      TEXT        NOT NULL DEFAULT '',
    collection_name  TEXT        NOT NULL DEFAULT 'app.bsky.feed.generator',
    link_label       TEXT        NOT NULL DEFAULT '',
    link_url         TEXT        NOT NULL DEFAULT '',
    require_media    BOOLEAN     NOT NULL DEFAULT FALSE,
    enabled          BOOLEAN     NOT NULL DEFAULT TRUE,
    published        BOOLEAN     NOT NULL DEFAULT FALSE,
    published_at     TIMESTAMPTZ,
    published_uri    TEXT,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (user_id, short_name)
);
