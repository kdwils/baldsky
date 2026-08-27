-- name: ListPipelineKeywords :many
SELECT id, pipeline_id, keyword, type, created_at
FROM pipeline_keywords
WHERE pipeline_id = sqlc.arg('pipeline_id');

-- name: DeletePipelineKeywords :exec
DELETE FROM pipeline_keywords WHERE pipeline_id = sqlc.arg('pipeline_id');

-- name: InsertPipelineKeywords :exec
INSERT INTO pipeline_keywords (pipeline_id, keyword, type)
SELECT sqlc.arg('pipeline_id'), k, sqlc.arg('type')::keyword_type
FROM unnest(sqlc.arg('keywords')::text[]) AS k;

-- name: ListPipelineLanguages :many
SELECT pipeline_id, language
FROM pipeline_languages
WHERE pipeline_id = sqlc.arg('pipeline_id');

-- name: DeletePipelineLanguages :exec
DELETE FROM pipeline_languages WHERE pipeline_id = sqlc.arg('pipeline_id');

-- name: InsertPipelineLanguages :exec
INSERT INTO pipeline_languages (pipeline_id, language)
SELECT sqlc.arg('pipeline_id'), l
FROM unnest(sqlc.arg('languages')::text[]) AS l
ON CONFLICT DO NOTHING;

-- name: ListPipelineBlockedDIDs :many
SELECT pipeline_id, did
FROM pipeline_blocked_dids
WHERE pipeline_id = sqlc.arg('pipeline_id');

-- name: DeletePipelineBlockedDIDs :exec
DELETE FROM pipeline_blocked_dids WHERE pipeline_id = sqlc.arg('pipeline_id');

-- name: InsertPipelineBlockedDIDs :exec
INSERT INTO pipeline_blocked_dids (pipeline_id, did)
SELECT sqlc.arg('pipeline_id'), d
FROM unnest(sqlc.arg('dids')::text[]) AS d
ON CONFLICT DO NOTHING;
