package tesclient

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// fakeTES is a minimal GA4GH TES server for tests. It records submitted tasks and
// returns a configured status per task id.
func fakeTES(taskStatus string) *httptest.Server {
	mux := http.NewServeMux()
	handle := func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPost:
			var task Task
			if err := json.NewDecoder(r.Body).Decode(&task); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			// Assign a deterministic id.
			task.ID = "task-1"
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": task.ID})
		case http.MethodGet:
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(TaskStatus{ID: "task-1", Status: taskStatus})
		}
	}
	mux.HandleFunc("/ga4gh/tes/v1/tasks", handle)
	mux.HandleFunc("/ga4gh/tes/v1/tasks/", handle)
	return httptest.NewServer(mux)
}

func TestCreateTaskReturnsID(t *testing.T) {
	ts := fakeTES("RUNNING")
	defer ts.Close()

	c := NewClient(ts.URL + "/") // trailing slash tolerated
	id, err := c.CreateTask(context.Background(), Task{
		Executors: []Executor{{Image: "nextflow:latest"}},
	})
	if err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if id == "" {
		t.Fatal("expected non-empty task id")
	}
}

func TestGetTask(t *testing.T) {
	ts := fakeTES("COMPLETE")
	defer ts.Close()

	c := NewClient(ts.URL)
	status, err := c.GetTask(context.Background(), "task-1")
	if err != nil {
		t.Fatalf("GetTask: %v", err)
	}
	if status.Status != "COMPLETE" {
		t.Fatalf("status = %q, want COMPLETE", status.Status)
	}
}

func TestExecutorCommandIsAlwaysSerialized(t *testing.T) {
	task := Task{Executors: []Executor{{Image: "nextflow:latest"}}}
	normalizeTask(&task)
	payload, err := json.Marshal(task)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	if !json.Valid(payload) {
		t.Fatal("payload is not valid JSON")
	}
	if !strings.Contains(string(payload), `"command":["/usr/local/bin/turbine-nextflow-entrypoint"]`) {
		t.Fatalf("marshal payload missing required non-empty command array: %s", payload)
	}
}

func TestIsTerminal(t *testing.T) {
	terminal := []string{StatusComplete, StatusExecutorErr, StatusSystemErr,
		StatusCanceled, StatusCanceling, StatusPreempted}
	for _, s := range terminal {
		if !IsTerminal(s) {
			t.Errorf("IsTerminal(%q) = false, want true", s)
		}
	}
	nonTerminal := []string{StatusQueued, StatusInitializing, StatusRunning,
		StatusPaused, StatusUnknown}
	for _, s := range nonTerminal {
		if IsTerminal(s) {
			t.Errorf("IsTerminal(%q) = true, want false", s)
		}
	}
}

func TestClientURLJoin(t *testing.T) {
	c := NewClient("http://host:8000/")
	if got := c.url("tasks"); got != "http://host:8000/ga4gh/tes/v1/tasks" {
		t.Fatalf("url = %q, want http://host:8000/ga4gh/tes/v1/tasks", got)
	}
}

