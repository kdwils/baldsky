-- name: CreatePipeline :one
INSERT INTO pipelines (
    user_id, short_name, display_name, description, collection_name,
    link_label, link_url, require_media, enabled
)
VALUES (
    sqlc.arg('user_id'), sqlc.arg('short_name'), sqlc.arg('display_name'), sqlc.arg('description'),
    sqlc.arg('collection_name'), sqlc.arg('link_label'), sqlc.arg('link_url'),
    sqlc.arg('require_media'), sqlc.arg('enabled')
)
RETURNING *;

-- name: GetPipeline :one
SELECT
    p.*,
    COALESCE(ARRAY_AGG(DISTINCT pk.keyword) FILTER (WHERE pk.type = 'primary'), '{}')::text[] AS keywords,
    COALESCE(ARRAY_AGG(DISTINCT pk.keyword) FILTER (WHERE pk.type = 'exclude'), '{}')::text[] AS exclude_keywords,
    COALESCE(ARRAY_AGG(DISTINCT pk.keyword) FILTER (WHERE pk.type = 'context_keyword'), '{}')::text[] AS context_keywords,
    COALESCE(ARRAY_AGG(DISTINCT pk.keyword) FILTER (WHERE pk.type = 'context_word'), '{}')::text[] AS context_words,
    COALESCE(ARRAY_AGG(DISTINCT pl.language) FILTER (WHERE pl.language IS NOT NULL), '{}')::text[] AS languages,
    COALESCE(ARRAY_AGG(DISTINCT pbd.did) FILTER (WHERE pbd.did IS NOT NULL), '{}')::text[] AS blocked_dids
FROM pipelines p
LEFT JOIN pipeline_keywords pk ON pk.pipeline_id = p.id
LEFT JOIN pipeline_languages pl ON pl.pipeline_id = p.id
LEFT JOIN pipeline_blocked_dids pbd ON pbd.pipeline_id = p.id
WHERE p.id = sqlc.arg('id')
GROUP BY p.id;

-- name: GetPipelineByUserAndShortName :one
SELECT
    p.*,
    COALESCE(ARRAY_AGG(DISTINCT pk.keyword) FILTER (WHERE pk.type = 'primary'), '{}')::text[] AS keywords,
    COALESCE(ARRAY_AGG(DISTINCT pk.keyword) FILTER (WHERE pk.type = 'exclude'), '{}')::text[] AS exclude_keywords,
    COALESCE(ARRAY_AGG(DISTINCT pk.keyword) FILTER (WHERE pk.type = 'context_keyword'), '{}')::text[] AS context_keywords,
    COALESCE(ARRAY_AGG(DISTINCT pk.keyword) FILTER (WHERE pk.type = 'context_word'), '{}')::text[] AS context_words,
    COALESCE(ARRAY_AGG(DISTINCT pl.language) FILTER (WHERE pl.language IS NOT NULL), '{}')::text[] AS languages,
    COALESCE(ARRAY_AGG(DISTINCT pbd.did) FILTER (WHERE pbd.did IS NOT NULL), '{}')::text[] AS blocked_dids
FROM pipelines p
LEFT JOIN pipeline_keywords pk ON pk.pipeline_id = p.id
LEFT JOIN pipeline_languages pl ON pl.pipeline_id = p.id
LEFT JOIN pipeline_blocked_dids pbd ON pbd.pipeline_id = p.id
WHERE p.user_id = sqlc.arg('user_id') AND p.short_name = sqlc.arg('short_name')
GROUP BY p.id;

-- name: ListPipelinesByUser :many
SELECT
    p.*,
    COALESCE(ARRAY_AGG(DISTINCT pk.keyword) FILTER (WHERE pk.type = 'primary'), '{}')::text[] AS keywords,
    COALESCE(ARRAY_AGG(DISTINCT pk.keyword) FILTER (WHERE pk.type = 'exclude'), '{}')::text[] AS exclude_keywords,
    COALESCE(ARRAY_AGG(DISTINCT pk.keyword) FILTER (WHERE pk.type = 'context_keyword'), '{}')::text[] AS context_keywords,
    COALESCE(ARRAY_AGG(DISTINCT pk.keyword) FILTER (WHERE pk.type = 'context_word'), '{}')::text[] AS context_words,
    COALESCE(ARRAY_AGG(DISTINCT pl.language) FILTER (WHERE pl.language IS NOT NULL), '{}')::text[] AS languages,
    COALESCE(ARRAY_AGG(DISTINCT pbd.did) FILTER (WHERE pbd.did IS NOT NULL), '{}')::text[] AS blocked_dids
FROM pipelines p
LEFT JOIN pipeline_keywords pk ON pk.pipeline_id = p.id
LEFT JOIN pipeline_languages pl ON pl.pipeline_id = p.id
LEFT JOIN pipeline_blocked_dids pbd ON pbd.pipeline_id = p.id
WHERE p.user_id = sqlc.arg('user_id')
GROUP BY p.id
ORDER BY p.created_at DESC;

-- name: ListEnabledPipelines :many
SELECT
    p.*,
    COALESCE(ARRAY_AGG(DISTINCT pk.keyword) FILTER (WHERE pk.type = 'primary'), '{}')::text[] AS keywords,
    COALESCE(ARRAY_AGG(DISTINCT pk.keyword) FILTER (WHERE pk.type = 'exclude'), '{}')::text[] AS exclude_keywords,
    COALESCE(ARRAY_AGG(DISTINCT pk.keyword) FILTER (WHERE pk.type = 'context_keyword'), '{}')::text[] AS context_keywords,
    COALESCE(ARRAY_AGG(DISTINCT pk.keyword) FILTER (WHERE pk.type = 'context_word'), '{}')::text[] AS context_words,
    COALESCE(ARRAY_AGG(DISTINCT pl.language) FILTER (WHERE pl.language IS NOT NULL), '{}')::text[] AS languages,
    COALESCE(ARRAY_AGG(DISTINCT pbd.did) FILTER (WHERE pbd.did IS NOT NULL), '{}')::text[] AS blocked_dids
FROM pipelines p
LEFT JOIN pipeline_keywords pk ON pk.pipeline_id = p.id
LEFT JOIN pipeline_languages pl ON pl.pipeline_id = p.id
LEFT JOIN pipeline_blocked_dids pbd ON pbd.pipeline_id = p.id
WHERE p.enabled = TRUE
GROUP BY p.id;

-- name: UpdatePipeline :one
UPDATE pipelines
SET
    display_name = sqlc.arg('display_name'),
    description = sqlc.arg('description'),
    collection_name = sqlc.arg('collection_name'),
    link_label = sqlc.arg('link_label'),
    link_url = sqlc.arg('link_url'),
    require_media = sqlc.arg('require_media'),
    enabled = sqlc.arg('enabled'),
    updated_at = NOW()
WHERE id = sqlc.arg('id')
RETURNING *;

-- name: DeletePipeline :exec
DELETE FROM pipelines WHERE id = sqlc.arg('id');

-- name: SetPipelinePublished :exec
UPDATE pipelines
SET
    published = sqlc.arg('published'),
    published_at = sqlc.narg('published_at'),
    published_uri = sqlc.narg('published_uri'),
    updated_at = NOW()
WHERE id = sqlc.arg('id');
