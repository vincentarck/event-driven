package api

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"

	"github.com/go-chi/chi/v5"
)

// JSON writes JSON with status.
func JSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// readAll caps request body size and returns raw bytes.
func readAll(r *http.Request, limit int64) ([]byte, error) {
	if limit <= 0 {
		limit = 1 << 20 // 1MB default
	}
	defer r.Body.Close()
	return io.ReadAll(http.MaxBytesReader(nil, r.Body, limit))
}

// isYAML checks content-type header for yaml.
func isYAML(r *http.Request) bool {
	ct := r.Header.Get("Content-Type")
	ct = strings.ToLower(ct)
	return strings.Contains(ct, "yaml") || strings.Contains(ct, "x-yaml")
}

// Router builds chi router with provided route registrations.
func Router(register func(r chi.Router)) http.Handler {
	r := chi.NewRouter()
	register(r)
	return r
}
