package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/vincentarck/workflow-orchestrator/internal/persistence"
	"github.com/vincentarck/workflow-orchestrator/internal/queue"
	"github.com/vincentarck/workflow-orchestrator/pkg/types"
	"gopkg.in/yaml.v3"
)

type App struct {
	DB        *pgxpool.Pool
	Queries   *persistence.Queries
	Publisher *queue.Publisher
	BaseURL   string // callback base url
}

type executionResponse struct {
	ID         string         `json:"id"`
	WorkflowID string         `json:"workflow_id"`
	Status     string         `json:"status"`
	CreatedAt  time.Time      `json:"created_at"`
	StartedAt  *time.Time     `json:"started_at,omitempty"`
	FinishedAt *time.Time     `json:"finished_at,omitempty"`
	Tasks      []taskResponse `json:"tasks"`
}

type taskResponse struct {
	ID         string     `json:"id"`
	Name       string     `json:"name"`
	OrderIndex int32      `json:"order_index"`
	Status     string     `json:"status"`
	Attempts   int32      `json:"attempts"`
	LastError  *string    `json:"last_error,omitempty"`
	StartedAt  *time.Time `json:"started_at,omitempty"`
	FinishedAt *time.Time `json:"finished_at,omitempty"`
}

func (a *App) Routes() http.Handler {
	return Router(func(r chi.Router) {
		r.Post("/workflows", a.postWorkflows)
		r.Post("/executions", a.postExecutions)
		r.Get("/executions/{id}", a.getExecution)
		r.Post("/tasks/{id}/complete", a.postTaskComplete)
		r.Post("/tasks/{id}/fail", a.postTaskFail)
	})
}

func (a *App) postWorkflows(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	body, err := readAll(r, 1<<20)
	if err != nil {
		JSON(w, 413, map[string]string{"error": "body too large"})
		return
	}

	var defJSON []byte
	if isYAML(r) {
		defJSON, err = parseYAMLToJSON(body)
	} else {
		var tmp map[string]any
		if err = json.Unmarshal(body, &tmp); err == nil {
			defJSON = body
		}
	}
	if err != nil {
		JSON(w, 400, map[string]string{"error": "invalid definition: " + err.Error()})
		return
	}

	var def types.WorkflowDefinition
	if err := json.Unmarshal(defJSON, &def); err != nil {
		JSON(w, 400, map[string]string{"error": "invalid body"})
		return
	}
	if err := validateWorkflow(def); err != nil {
		JSON(w, 400, map[string]string{"error": err.Error()})
		return
	}

	wid := uuid.New()
	id := toPgUUID(wid)
	if err := a.Queries.InsertWorkflow(ctx, persistence.InsertWorkflowParams{ID: id, Name: def.Name, Definition: defJSON}); err != nil {
		JSON(w, 500, map[string]string{"error": err.Error()})
		return
	}
	JSON(w, 201, map[string]string{"id": wid.String(), "name": def.Name})
}

func (a *App) postExecutions(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	var req struct {
		WorkflowID string `json:"workflow_id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		JSON(w, 400, map[string]string{"error": "invalid json"})
		return
	}
	if req.WorkflowID == "" {
		JSON(w, 400, map[string]string{"error": "workflow_id required"})
		return
	}

	wfUUID, err := uuid.Parse(req.WorkflowID)
	if err != nil {
		JSON(w, 400, map[string]string{"error": "invalid workflow_id"})
		return
	}
	wfID := toPgUUID(wfUUID)
	wf, err := a.Queries.GetWorkflow(ctx, wfID)
	if err != nil {
		JSON(w, 404, map[string]string{"error": "workflow not found"})
		return
	}

	var def types.WorkflowDefinition
	if err := json.Unmarshal(wf.Definition, &def); err != nil {
		JSON(w, 500, map[string]string{"error": "corrupt workflow definition"})
		return
	}
	if len(def.Tasks) == 0 {
		JSON(w, 400, map[string]string{"error": "workflow has no tasks"})
		return
	}

	execUUID := uuid.New()
	execID := toPgUUID(execUUID)

	tx, err := a.DB.Begin(ctx)
	if err != nil {
		JSON(w, 500, map[string]string{"error": "begin tx failed"})
		return
	}
	defer tx.Rollback(ctx)

	qtx := a.Queries.WithTx(tx)
	if err := qtx.CreateExecution(ctx, persistence.CreateExecutionParams{ID: execID, WorkflowID: wfID, Status: "PENDING"}); err != nil {
		JSON(w, 500, map[string]string{"error": err.Error()})
		return
	}

	type createdTask struct {
		uuid uuid.UUID
		spec types.TaskSpec
		ord  int32
	}
	created := make([]createdTask, len(def.Tasks))
	for i, ts := range def.Tasks {
		tid := uuid.New()
		taskID := toPgUUID(tid)
		if err := qtx.CreateExecutionTask(ctx, persistence.CreateExecutionTaskParams{
			ID: taskID, ExecutionID: execID, TaskName: ts.Name, OrderIndex: int32(i), Status: "PENDING",
		}); err != nil {
			JSON(w, 500, map[string]string{"error": err.Error()})
			return
		}
		created[i] = createdTask{uuid: tid, spec: ts, ord: int32(i)}
	}

	if err := tx.Commit(ctx); err != nil {
		JSON(w, 500, map[string]string{"error": err.Error()})
		return
	}

	now := time.Now().UTC()
	startedAt := timestamptzFromTime(now)
	if err := a.Queries.UpdateExecutionStatus(ctx, persistence.UpdateExecutionStatusParams{
		ID: execID, Status: "RUNNING", StartedAt: startedAt,
	}); err != nil {
		JSON(w, 500, map[string]string{"error": err.Error()})
		return
	}

	first := created[0]
	if err := a.Queries.UpdateTaskStatus(ctx, persistence.UpdateTaskStatusParams{
		ID: toPgUUID(first.uuid), Status: "RUNNING", Attempts: 0, LastError: pgtype.Text{}, StartedAt: startedAt,
	}); err != nil {
		JSON(w, 500, map[string]string{"error": err.Error()})
		return
	}

	msg := queue.TaskMessage{
		ExecutionID:     execUUID.String(),
		TaskID:          first.uuid.String(),
		TaskName:        first.spec.Name,
		TaskType:        first.spec.Type,
		Params:          first.spec.Params,
		CallbackBaseURL: a.BaseURL,
	}
	if err := a.Publisher.PublishTask(ctx, msg); err != nil {
		JSON(w, 500, map[string]string{"error": "publish failed: " + err.Error()})
		return
	}

	JSON(w, 201, map[string]string{"id": execUUID.String()})
}

func (a *App) getExecution(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	idStr := chi.URLParam(r, "id")
	execUUID, err := uuid.Parse(idStr)
	if err != nil {
		JSON(w, 400, map[string]string{"error": "invalid id"})
		return
	}
	execID := toPgUUID(execUUID)
	exec, err := a.Queries.GetExecutionWithStatus(ctx, execID)
	if err != nil {
		JSON(w, 404, map[string]string{"error": "not found"})
		return
	}
	tasks, err := a.Queries.ListTasksByExecution(ctx, execID)
	if err != nil {
		JSON(w, 500, map[string]string{"error": err.Error()})
		return
	}

	resp := executionResponse{
		ID:         uuidString(exec.ID),
		WorkflowID: uuidString(exec.WorkflowID),
		Status:     exec.Status,
		CreatedAt:  exec.CreatedAt.Time,
		StartedAt:  timestamptzToTimePtr(exec.StartedAt),
		FinishedAt: timestamptzToTimePtr(exec.FinishedAt),
	}
	resp.Tasks = make([]taskResponse, 0, len(tasks))
	for _, t := range tasks {
		resp.Tasks = append(resp.Tasks, taskResponse{
			ID:         uuidString(t.ID),
			Name:       t.TaskName,
			OrderIndex: t.OrderIndex,
			Status:     t.Status,
			Attempts:   t.Attempts,
			LastError:  textToPtr(t.LastError),
			StartedAt:  timestamptzToTimePtr(t.StartedAt),
			FinishedAt: timestamptzToTimePtr(t.FinishedAt),
		})
	}

	JSON(w, 200, resp)
}

func (a *App) postTaskComplete(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	taskIDStr := chi.URLParam(r, "id")
	taskUUID, err := uuid.Parse(taskIDStr)
	if err != nil {
		JSON(w, 400, map[string]string{"error": "invalid task id"})
		return
	}

	var req struct {
		Output  any `json:"output"`
		Metrics struct {
			DurationMS int `json:"duration_ms"`
		} `json:"metrics"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil && !errors.Is(err, io.EOF) {
		JSON(w, 400, map[string]string{"error": "invalid json"})
		return
	}

	tx, err := a.DB.Begin(ctx)
	if err != nil {
		JSON(w, 500, map[string]string{"error": "begin tx failed"})
		return
	}
	defer tx.Rollback(ctx)

	qtx := a.Queries.WithTx(tx)
	taskID := toPgUUID(taskUUID)
	task, err := qtx.GetTask(ctx, taskID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			JSON(w, 404, map[string]string{"error": "task not found"})
			return
		}
		JSON(w, 500, map[string]string{"error": err.Error()})
		return
	}

	if task.Status == "SUCCESS" {
		JSON(w, 200, map[string]string{"status": "already success"})
		return
	}
	if task.Status == "FAILED" {
		JSON(w, 200, map[string]string{"status": "already failed"})
		return
	}

	exec, err := qtx.GetExecutionWithStatus(ctx, task.ExecutionID)
	if err != nil {
		JSON(w, 500, map[string]string{"error": err.Error()})
		return
	}

	wf, err := qtx.GetWorkflow(ctx, exec.WorkflowID)
	if err != nil {
		JSON(w, 500, map[string]string{"error": err.Error()})
		return
	}
	var def types.WorkflowDefinition
	if err := json.Unmarshal(wf.Definition, &def); err != nil {
		JSON(w, 500, map[string]string{"error": "corrupt workflow definition"})
		return
	}

	now := time.Now().UTC()
	finishedAt := timestamptzFromTime(now)
	attempts := task.Attempts + 1
	if err := qtx.UpdateTaskStatus(ctx, persistence.UpdateTaskStatusParams{
		ID: task.ID, Status: "SUCCESS", Attempts: attempts, LastError: pgtype.Text{}, StartedAt: task.StartedAt, FinishedAt: finishedAt,
	}); err != nil {
		JSON(w, 500, map[string]string{"error": err.Error()})
		return
	}

	var nextTask *persistence.ExecutionTask
	next, err := qtx.GetNextTask(ctx, persistence.GetNextTaskParams{ExecutionID: task.ExecutionID, OrderIndex: task.OrderIndex})
	switch {
	case err == nil:
		nextTask = &next
	case errors.Is(err, pgx.ErrNoRows):
		nextTask = nil
	default:
		JSON(w, 500, map[string]string{"error": err.Error()})
		return
	}

	var nextSpec *types.TaskSpec
	enqueueNext := false
	if nextTask != nil {
		idx := int(nextTask.OrderIndex)
		if idx >= len(def.Tasks) {
			JSON(w, 500, map[string]string{"error": fmt.Sprintf("next task index %d out of range", idx)})
			return
		}
		spec := def.Tasks[idx]
		if nextTask.Status == "PENDING" {
			if err := qtx.UpdateTaskStatus(ctx, persistence.UpdateTaskStatusParams{
				ID:         nextTask.ID,
				Status:     "RUNNING",
				Attempts:   nextTask.Attempts,
				LastError:  pgtype.Text{},
				StartedAt:  timestamptzFromTime(now),
				FinishedAt: pgtype.Timestamptz{},
			}); err != nil {
				JSON(w, 500, map[string]string{"error": err.Error()})
				return
			}
			nextSpec = &spec
			enqueueNext = true
		}
	} else {
		if err := qtx.UpdateExecutionStatus(ctx, persistence.UpdateExecutionStatusParams{
			ID:         exec.ID,
			Status:     "SUCCESS",
			StartedAt:  exec.StartedAt,
			FinishedAt: finishedAt,
		}); err != nil {
			JSON(w, 500, map[string]string{"error": err.Error()})
			return
		}
	}

	if err := tx.Commit(ctx); err != nil {
		JSON(w, 500, map[string]string{"error": err.Error()})
		return
	}

	if enqueueNext && nextSpec != nil {
		msg := queue.TaskMessage{
			ExecutionID:     uuidString(task.ExecutionID),
			TaskID:          uuidString(nextTask.ID),
			TaskName:        nextSpec.Name,
			TaskType:        nextSpec.Type,
			Params:          nextSpec.Params,
			CallbackBaseURL: a.BaseURL,
		}
		if err := a.Publisher.PublishTask(ctx, msg); err != nil {
			JSON(w, 500, map[string]string{"error": "publish failed: " + err.Error()})
			return
		}
	}

	JSON(w, 200, map[string]string{"status": "success"})
}

func (a *App) postTaskFail(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	taskIDStr := chi.URLParam(r, "id")
	taskUUID, err := uuid.Parse(taskIDStr)
	if err != nil {
		JSON(w, 400, map[string]string{"error": "invalid task id"})
		return
	}

	var req struct {
		Error string `json:"error"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil && !errors.Is(err, io.EOF) {
		JSON(w, 400, map[string]string{"error": "invalid json"})
		return
	}
	if req.Error == "" {
		JSON(w, 400, map[string]string{"error": "error message required"})
		return
	}

	tx, err := a.DB.Begin(ctx)
	if err != nil {
		JSON(w, 500, map[string]string{"error": "begin tx failed"})
		return
	}
	defer tx.Rollback(ctx)

	qtx := a.Queries.WithTx(tx)
	taskID := toPgUUID(taskUUID)
	task, err := qtx.GetTask(ctx, taskID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			JSON(w, 404, map[string]string{"error": "task not found"})
			return
		}
		JSON(w, 500, map[string]string{"error": err.Error()})
		return
	}

	if task.Status == "FAILED" {
		JSON(w, 200, map[string]string{"status": "already failed"})
		return
	}
	if task.Status == "SUCCESS" {
		JSON(w, 200, map[string]string{"status": "already success"})
		return
	}

	exec, err := qtx.GetExecutionWithStatus(ctx, task.ExecutionID)
	if err != nil {
		JSON(w, 500, map[string]string{"error": err.Error()})
		return
	}

	now := time.Now().UTC()
	finishedAt := timestamptzFromTime(now)
	attempts := task.Attempts + 1
	if err := qtx.UpdateTaskStatus(ctx, persistence.UpdateTaskStatusParams{
		ID:         task.ID,
		Status:     "FAILED",
		Attempts:   attempts,
		LastError:  textFromString(req.Error),
		StartedAt:  task.StartedAt,
		FinishedAt: finishedAt,
	}); err != nil {
		JSON(w, 500, map[string]string{"error": err.Error()})
		return
	}

	if err := qtx.UpdateExecutionStatus(ctx, persistence.UpdateExecutionStatusParams{
		ID:         exec.ID,
		Status:     "FAILED",
		StartedAt:  exec.StartedAt,
		FinishedAt: finishedAt,
	}); err != nil {
		JSON(w, 500, map[string]string{"error": err.Error()})
		return
	}

	if err := tx.Commit(ctx); err != nil {
		JSON(w, 500, map[string]string{"error": err.Error()})
		return
	}

	JSON(w, 200, map[string]string{"status": "failed"})
}

// parseYAMLToJSON normalizes YAML to JSON bytes.
func parseYAMLToJSON(b []byte) ([]byte, error) {
	var v any
	if err := yaml.Unmarshal(b, &v); err != nil {
		return nil, err
	}
	norm, err := normalizeYAML(v)
	if err != nil {
		return nil, err
	}
	return json.Marshal(norm)
}

func normalizeYAML(v any) (any, error) {
	switch t := v.(type) {
	case map[string]any:
		m := map[string]any{}
		for k, val := range t {
			nv, err := normalizeYAML(val)
			if err != nil {
				return nil, err
			}
			m[k] = nv
		}
		return m, nil
	case map[any]any:
		m := map[string]any{}
		for k, val := range t {
			s, ok := k.(string)
			if !ok {
				return nil, errors.New("yaml key not string")
			}
			nv, err := normalizeYAML(val)
			if err != nil {
				return nil, err
			}
			m[s] = nv
		}
		return m, nil
	case []any:
		arr := make([]any, len(t))
		for i, val := range t {
			nv, err := normalizeYAML(val)
			if err != nil {
				return nil, err
			}
			arr[i] = nv
		}
		return arr, nil
	default:
		return v, nil
	}
}

func validateWorkflow(wf types.WorkflowDefinition) error {
	if wf.Name == "" {
		return errors.New("name required")
	}
	if len(wf.Tasks) == 0 {
		return errors.New("tasks must be >= 1")
	}
	for idx, t := range wf.Tasks {
		if t.Name == "" {
			return fmt.Errorf("tasks[%d]: name required", idx)
		}
		switch t.Type {
		case "sleep":
			val, ok := t.Params["duration_ms"]
			if !ok {
				return fmt.Errorf("tasks[%d]: sleep.duration_ms required", idx)
			}
			switch val.(type) {
			case int, int64, float64, uint64:
			default:
				return fmt.Errorf("tasks[%d]: sleep.duration_ms must be a number", idx)
			}
		case "http":
			method, ok1 := t.Params["method"].(string)
			url, ok2 := t.Params["url"].(string)
			if !ok1 || !ok2 || method == "" || url == "" {
				return fmt.Errorf("tasks[%d]: http.method and http.url required", idx)
			}
		default:
			return fmt.Errorf("tasks[%d]: unsupported type %q", idx, t.Type)
		}
	}
	return nil
}

func toPgUUID(u uuid.UUID) pgtype.UUID {
	var b [16]byte
	copy(b[:], u[:])
	return pgtype.UUID{Bytes: b, Valid: true}
}

func uuidString(id pgtype.UUID) string {
	if !id.Valid {
		return ""
	}
	v, err := uuid.FromBytes(id.Bytes[:])
	if err != nil {
		return ""
	}
	return v.String()
}

func timestamptzFromTime(t time.Time) pgtype.Timestamptz {
	return pgtype.Timestamptz{Time: t, Valid: true}
}

func timestamptzToTimePtr(ts pgtype.Timestamptz) *time.Time {
	if !ts.Valid {
		return nil
	}
	t := ts.Time
	return &t
}

func textToPtr(t pgtype.Text) *string {
	if !t.Valid {
		return nil
	}
	val := t.String
	return &val
}

func textFromString(s string) pgtype.Text {
	if s == "" {
		return pgtype.Text{}
	}
	return pgtype.Text{String: s, Valid: true}
}
