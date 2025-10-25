-- name: CreateExecution :exec
INSERT INTO executions (id, workflow_id, status)
VALUES ($1, $2, $3);

-- name: GetExecutionWithStatus :one
SELECT id, workflow_id, status, created_at, started_at, finished_at
FROM executions
WHERE id = $1;

-- name: UpdateExecutionStatus :exec
UPDATE executions
SET status = $2,
	started_at = $3,
	finished_at = $4
WHERE id = $1;
