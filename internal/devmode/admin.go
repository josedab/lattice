package devmode

import (
	"encoding/json"
	"net/http"
	"strings"
)

// RegisterAdminEndpoints registers DevMode admin API endpoints.
// The recorder must be non-nil; call this only when DevMode is enabled.
func RegisterAdminEndpoints(mux interface {
	HandleFunc(string, http.HandlerFunc)
}, recorder *Recorder) {
	if recorder == nil {
		return
	}

	mux.HandleFunc("/v1/devmode/recordings", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.Method {
		case http.MethodGet:
			recordings := recorder.ListRecordings()
			json.NewEncoder(w).Encode(map[string]any{"recordings": recordings})
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	})

	mux.HandleFunc("/v1/devmode/recordings/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		id := strings.TrimPrefix(r.URL.Path, "/v1/devmode/recordings/")
		if id == "" {
			http.Error(w, "recording ID required", http.StatusBadRequest)
			return
		}

		switch r.Method {
		case http.MethodGet:
			rec, ok := recorder.GetRecording(id)
			if !ok {
				http.Error(w, "recording not found", http.StatusNotFound)
				return
			}
			json.NewEncoder(w).Encode(rec)
		case http.MethodDelete:
			if err := recorder.DeleteRecording(id); err != nil {
				http.Error(w, err.Error(), http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	})

	mux.HandleFunc("/v1/devmode/stats", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		stats := recorder.GetStats()
		json.NewEncoder(w).Encode(stats)
	})

	mux.HandleFunc("/v1/devmode/mode", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.Method {
		case http.MethodGet:
			json.NewEncoder(w).Encode(map[string]string{
				"mode": recorder.GetMode().String(),
			})
		case http.MethodPost:
			var req struct {
				Mode string `json:"mode"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, "invalid request body", http.StatusBadRequest)
				return
			}
			switch strings.ToLower(req.Mode) {
			case "record":
				recorder.SetMode(ModeRecord)
			case "replay":
				recorder.SetMode(ModeReplay)
			case "mock":
				recorder.SetMode(ModeMock)
			case "passthrough", "disabled":
				recorder.SetMode(ModePassthrough)
			default:
				http.Error(w, "invalid mode (valid: record, replay, mock, passthrough)", http.StatusBadRequest)
				return
			}
			json.NewEncoder(w).Encode(map[string]string{"mode": req.Mode})
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	})
}
