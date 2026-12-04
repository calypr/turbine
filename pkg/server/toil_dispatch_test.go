package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/calypr/turbine/pkg/client/tes"
	"github.com/calypr/turbine/pkg/config"
	"github.com/calypr/turbine/pkg/runner"
	wes "github.com/calypr/turbine/pkg/server/generated/wes"
)

func TestToilRecoversAcceptedTESSubmission(t *testing.T) {
	var accepted, lookups atomic.Int32
	var dispatchToken atomic.Value
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/ga4gh/tes/v1/tasks":
			var task tes.Task
			if err := json.NewDecoder(r.Body).Decode(&task); err != nil || task.Tags[runner.DispatchTokenTag] == "" {
				http.Error(w, "missing dispatch claim", http.StatusBadRequest)
				return
			}
			dispatchToken.Store(task.Tags[runner.DispatchTokenTag])
			accepted.Add(1)
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte("{"))
		case r.Method == http.MethodGet && r.URL.Path == "/ga4gh/tes/v1/tasks":
			lookups.Add(1)
			_ = json.NewEncoder(w).Encode(map[string][]tes.Task{
				"tasks": {{ID: "tes-toil-1", Tags: map[string]string{runner.DispatchTokenTag: dispatchToken.Load().(string)}}},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/ga4gh/tes/v1/tasks/tes-toil-1":
			_, _ = w.Write([]byte(`{"id":"tes-toil-1","state":"COMPLETE"}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer backend.Close()
	server, db := newTestServer()
	if err := server.SetupRunners(config.Config{
		Engines: map[string]config.EngineConfig{"toil": {Toil: &config.ToilConfig{Image: "toil:local"}}},
		Tes:     config.TesConfig{Endpoint: backend.URL},
		S3:      config.S3Config{AccessKey: "fixture-key", SecretKey: "fixture-secret"},
	}); err != nil {
		t.Fatal(err)
	}
	id, err := db.AddRun(wes.RunRequest{WorkflowUrl: "wf.cwl"}, "toil")
	if err != nil {
		t.Fatal(err)
	}
	watcher := NewWatcher(server)
	defer watcher.Stop()
	watcher.tick()
	restarted := NewWatcher(server)
	defer restarted.Stop()
	restarted.tick()
	restarted.tick()
	rec, err := db.GetRun(id)
	if err != nil {
		t.Fatal(err)
	}
	if accepted.Load() != 1 || lookups.Load() == 0 || rec.BackendID != "tes-toil-1" || rec.State != wes.COMPLETE {
		t.Fatalf("accepted=%d lookups=%d backendID=%q state=%s, want one accepted submission recovered as COMPLETE", accepted.Load(), lookups.Load(), rec.BackendID, rec.State)
	}
}

func TestToilRegistrationRequiresSharedS3JobStore(t *testing.T) {
	server, _ := newTestServer()
	cfg := config.Config{
		Engines: map[string]config.EngineConfig{"toil": {Toil: &config.ToilConfig{Image: "toil:local"}}},
		Tes:     config.TesConfig{Endpoint: "http://tes.invalid"},
	}
	err := server.SetupRunners(cfg)
	if err == nil || !strings.Contains(err.Error(), "s3.access_key and s3.secret_key") {
		t.Fatalf("SetupRunners = %v, want missing S3 credential error", err)
	}
	if _, registered := server.engines["toil"]; registered {
		t.Fatal("Toil registered without a shared job store")
	}
}
