package tesclient

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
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

// fakeTESWithLogs is a minimal GA4GH TES server that returns a task with a
// populated log set, and a list endpoint that honors tag filtering. It records
// the last ListTasks query (url.Values) so tests can assert on it.
func fakeTESWithLogs(taskStatus string, taskID string, tags map[string]string) (*httptest.Server, *url.Values) {
	var lastListQuery url.Values
	mux := http.NewServeMux()

	// Single task with a log entry.
	mux.HandleFunc("/ga4gh/tes/v1/tasks/"+taskID, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		// Echo the view param back so a test can assert the client requested FULL.
		_ = r.URL.Query().Get("view")
		_ = json.NewEncoder(w).Encode(TaskStatus{
			ID:     taskID,
			Status: taskStatus,
			Logs: []*TaskLog{
				{
					StartTime:  "2026-01-01T00:00:00Z",
					EndTime:    "2026-01-01T00:00:30Z",
					SystemLogs: []string{"host: worker-001"},
					Logs: []*ExecutorLog{
						{
							StartTime:  "2026-01-01T00:00:01Z",
							EndTime:    "2026-01-01T00:00:29Z",
							Stdout:     "s3://bucket/runs/run-1/out.stdout",
							Stderr:     "s3://bucket/runs/run-1/out.stderr",
							ExitCode:   0,
						},
					},
				},
			},
		})
	})

	// List endpoint that returns a small fixed set of tasks and records the query.
	mux.HandleFunc("/ga4gh/tes/v1/tasks", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		lastListQuery = r.URL.Query()
		// Build a page of one task.
		tasks := []TaskStatus{
			{
				ID:     taskID,
				Status: taskStatus,
				Logs: []*TaskLog{
					{
						Logs: []*ExecutorLog{{Stdout: "s3://x", Stderr: "s3://y", ExitCode: 0}},
					},
				},
			},
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"tasks": tasks, "next_page_token": ""})
	})

	return httptest.NewServer(mux), &lastListQuery
}

func TestGetTaskCarriesLogs(t *testing.T) {
	ts, _ := fakeTESWithLogs("COMPLETE", "task-1", nil)
	defer ts.Close()

	c := NewClient(ts.URL)
	status, err := c.GetTask(context.Background(), "task-1")
	if err != nil {
		t.Fatalf("GetTask: %v", err)
	}
	if status.Status != "COMPLETE" {
		t.Fatalf("status = %q, want COMPLETE", status.Status)
	}
	if len(status.Logs) != 1 {
		t.Fatalf("expected 1 task log, got %d", len(status.Logs))
	}
	if len(status.Logs[0].Logs) != 1 {
		t.Fatalf("expected 1 executor log, got %d", len(status.Logs[0].Logs))
	}
	el := status.Logs[0].Logs[0]
	if el.Stdout != "s3://bucket/runs/run-1/out.stdout" {
		t.Errorf("stdout = %q, want the fixture URL", el.Stdout)
	}
	if el.ExitCode != 0 {
		t.Errorf("exit_code = %d, want 0", el.ExitCode)
	}
}

func TestListTasksSendsFilterParams(t *testing.T) {
	ts, lastQuery := fakeTESWithLogs("COMPLETE", "task-1", map[string]string{"turbine.run_id": "run-1"})
	defer ts.Close()

	c := NewClient(ts.URL)
	page, err := c.ListTasks(context.Background(), ListTasksFilter{
		Tags:     map[string]string{"turbine.run_id": "run-1"},
		PageSize: 10,
	})
	if err != nil {
		t.Fatalf("ListTasks: %v", err)
	}
	if len(page.Tasks) != 1 {
		t.Fatalf("expected 1 task, got %d", len(page.Tasks))
	}
	if lastQuery == nil {
		t.Fatal("server did not record the query")
	}
	if got := (*lastQuery).Get("view"); got != "FULL" {
		t.Errorf("view = %q, want FULL", got)
	}
	if got := (*lastQuery).Get("page_size"); got != "10" {
		t.Errorf("page_size = %q, want 10", got)
	}
	// The tag_key/tag_value params are repeated.
	keys := (*lastQuery)["tag_key"]
	if len(keys) != 1 || keys[0] != "turbine.run_id" {
		t.Errorf("tag_key = %v, want [turbine.run_id]", keys)
	}
	vals := (*lastQuery)["tag_value"]
	if len(vals) != 1 || vals[0] != "run-1" {
		t.Errorf("tag_value = %v, want [run-1]", vals)
	}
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
