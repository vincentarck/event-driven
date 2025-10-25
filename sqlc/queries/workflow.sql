-- name: InsertWorkflow :exec
INSERT INTO workflows (id, name, definition)
VALUES ($1, $2, $3);

-- name: GetWorkflow :one
SELECT id, name, definition, created_at
FROM workflows
WHERE id = $1;
