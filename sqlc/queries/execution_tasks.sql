-- name: CreateExecutionTask :exec
INSERT INTO execution_tasks (id, execution_id, task_name, order_index, status)
VALUES ($1, $2, $3, $4, $5);

-- name: ListTasksByExecution :many
SELECT id, execution_id, task_name, order_index, status, attempts, last_error, started_at, finished_at
FROM execution_tasks
WHERE execution_id = $1
ORDER BY order_index ASC;

-- name: GetTask :one
SELECT id, execution_id, task_name, order_index, status, attempts, last_error, started_at, finished_at
FROM execution_tasks
WHERE id = $1;

-- name: GetNextTask :one
SELECT id, execution_id, task_name, order_index, status, attempts, last_error, started_at, finished_at
FROM execution_tasks
WHERE execution_id = $1
    AND order_index > $2
ORDER BY order_index ASC
LIMIT 1;

-- name: UpdateTaskStatus :exec
UPDATE execution_tasks
SET status = $2,
    attempts = $3,
    last_error = $4,
    started_at = $5,
    finished_at = $6
WHERE id = $1;
