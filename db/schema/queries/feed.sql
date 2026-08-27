-- name: InsertPost :exec
INSERT INTO post (uri, cid, indexed_at, feed_name, pipeline_id)
VALUES (sqlc.arg('uri'), sqlc.arg('cid'), sqlc.arg('indexed_at'), sqlc.arg('feed_name'), sqlc.narg('pipeline_id'))
ON CONFLICT DO NOTHING;

-- name: DeletePost :exec
DELETE FROM post WHERE uri = sqlc.arg('uri');

-- name: DeletePosts :exec
DELETE FROM post WHERE uri = ANY(sqlc.arg('uris')::text[]);

-- name: DeletePostsByPipelineID :exec
DELETE FROM post WHERE pipeline_id = sqlc.arg('pipeline_id');

-- name: BackfillPostPipelineID :execrows
UPDATE post SET pipeline_id = sqlc.arg('pipeline_id')
WHERE feed_name = sqlc.arg('feed_name') AND pipeline_id IS NULL;

-- name: GetFeedPage :many
SELECT uri, cid, indexed_at FROM post
WHERE feed_name = sqlc.arg('feed_name')
AND (
    sqlc.narg('cursor_indexed_at')::text IS NULL
    OR indexed_at < sqlc.narg('cursor_indexed_at')
    OR (indexed_at = sqlc.narg('cursor_indexed_at') AND cid < sqlc.narg('cursor_cid'))
)
ORDER BY indexed_at DESC, cid DESC
LIMIT sqlc.arg('limit');

-- name: GetFeedPageByPipelineID :many
SELECT uri, cid, indexed_at FROM post
WHERE pipeline_id = sqlc.arg('pipeline_id')
AND (
    sqlc.narg('cursor_indexed_at')::text IS NULL
    OR indexed_at < sqlc.narg('cursor_indexed_at')
    OR (indexed_at = sqlc.narg('cursor_indexed_at') AND cid < sqlc.narg('cursor_cid'))
)
ORDER BY indexed_at DESC, cid DESC
LIMIT sqlc.arg('limit');

-- name: GetCursor :one
SELECT cursor FROM sub_state WHERE service = sqlc.arg('service');

-- name: UpsertCursor :exec
INSERT INTO sub_state (service, cursor)
VALUES (sqlc.arg('service'), sqlc.arg('cursor'))
ON CONFLICT (service) DO UPDATE SET cursor = excluded.cursor;

-- name: RecordView :exec
INSERT INTO pipeline_stats (feed_name, total_views, last_viewed_at, pipeline_id)
VALUES (sqlc.arg('feed_name'), 1, sqlc.arg('last_viewed_at'), sqlc.narg('pipeline_id'))
ON CONFLICT (feed_name) DO UPDATE SET
    total_views = pipeline_stats.total_views + 1,
    last_viewed_at = excluded.last_viewed_at;

-- name: GetFeedStats :one
SELECT feed_name, total_views, last_viewed_at
FROM pipeline_stats
WHERE feed_name = sqlc.arg('feed_name');

-- name: GetPipelineStats :one
SELECT feed_name, total_views, last_viewed_at, pipeline_id
FROM pipeline_stats
WHERE pipeline_id = sqlc.arg('pipeline_id');

-- name: ListPipelineStatsByUser :many
SELECT ps.feed_name, ps.total_views, ps.last_viewed_at, ps.pipeline_id
FROM pipeline_stats ps
JOIN pipelines p ON p.id = ps.pipeline_id
WHERE p.user_id = sqlc.arg('user_id')
ORDER BY ps.total_views DESC;