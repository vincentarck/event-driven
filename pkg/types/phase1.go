package types

// WorkflowDefinition represents the minimal DSL we support in Phase 1.
type WorkflowDefinition struct {
	Name  string     `json:"name"`
	Tasks []TaskSpec `json:"tasks"`
}

type TaskSpec struct {
	Name   string                 `json:"name"`
	Type   string                 `json:"type"`
	Params map[string]any         `json:"params"`
}
