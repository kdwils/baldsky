-- name: CreateUser :one
INSERT INTO users (email, password_hash, display_name, role)
VALUES (sqlc.arg('email'), sqlc.arg('password_hash'), sqlc.arg('display_name'), sqlc.arg('role'))
RETURNING *;

-- name: GetUserByEmail :one
SELECT * FROM users WHERE email = sqlc.arg('email');

-- name: GetUserByID :one
SELECT * FROM users WHERE id = sqlc.arg('id');

-- name: UpdateUserPassword :exec
UPDATE users SET password_hash = sqlc.arg('password_hash'), updated_at = NOW() WHERE id = sqlc.arg('id');

-- name: UpdateUserDisplayName :exec
UPDATE users SET display_name = sqlc.arg('display_name'), updated_at = NOW() WHERE id = sqlc.arg('id');
