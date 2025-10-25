CREATE TABLE IF NOT EXISTS workflows (
     id UUID PRIMARY KEY,
     name TEXT NOT NULL,
     definition JSONB NOT NULL,
     created_at TIMESTAMPTZ NOT NULL DEFAULT now()
   );

   CREATE TABLE IF NOT EXISTS executions (
     id UUID PRIMARY KEY,
     workflow_id UUID NOT NULL REFERENCES workflows(id) ON DELETE CASCADE,
     status TEXT NOT NULL CHECK (status IN ('PENDING','RUNNING','SUCCESS','FAILED')),
     created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
     started_at TIMESTAMPTZ,
     finished_at TIMESTAMPTZ
   );

   CREATE TABLE IF NOT EXISTS execution_tasks (
     id UUID PRIMARY KEY,
     execution_id UUID NOT NULL REFERENCES executions(id) ON DELETE CASCADE,
     task_name TEXT NOT NULL,
     order_index INT NOT NULL,
     status TEXT NOT NULL CHECK (status IN ('PENDING','RUNNING','SUCCESS','FAILED')),
     attempts INT NOT NULL DEFAULT 0,
     last_error TEXT,
     started_at TIMESTAMPTZ,
     finished_at TIMESTAMPTZ
   );

   CREATE INDEX IF NOT EXISTS idx_execution_tasks_exec ON execution_tasks(execution_id);