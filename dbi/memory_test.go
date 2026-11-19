package dbi

import (
	"testing"

	"github.com/calypr/turbine/apigen/server/wes"
)

func TestMemoryAddGetUpdate(t *testing.T) {
	db := NewMemory()

	// Not connected: operations must fail.
	if _, err := db.AddRun(wes.RunRequest{WorkflowType: "CWL"}, "nextflow"); err == nil {
		t.Fatal("expected error before Connect")
	}

	if err := db.Connect(); err != nil {
		t.Fatalf("Connect: %v", err)
	}

	params := map[string]interface{}{"in": "a.bam"}
	tags := map[string]string{"name": "r"}
	req := wes.RunRequest{
		WorkflowType:        "CWL",
		WorkflowTypeVersion: "v1.2",
		WorkflowUrl:         "workflow.cwl",
		WorkflowParams:      &params,
		Tags:                &tags,
	}

	id, err := db.AddRun(req, "nextflow")
	if err != nil {
		t.Fatalf("AddRun: %v", err)
	}

	got, err := db.GetRun(id)
	if err != nil {
		t.Fatalf("GetRun: %v", err)
	}
	if got.Request.WorkflowUrl != req.WorkflowUrl || got.Request.WorkflowType != "CWL" {
		t.Fatalf("GetRun mismatch: %+v", got)
	}
	if got.State != wes.INITIALIZING {
		t.Fatalf("initial state = %q, want INITIALIZING", got.State)
	}
	if got.EngineName != "nextflow" {
		t.Fatalf("engine = %q, want nextflow", got.EngineName)
	}

	// Mutating the returned copy must not affect stored state.
	got.Request.WorkflowUrl = "changed.cwl"
	(*got.Request.WorkflowParams)["in"] = "mutated.bam"
	again, _ := db.GetRun(id)
	if again.Request.WorkflowUrl != "workflow.cwl" {
		t.Fatalf("stored run was mutated through returned copy: %q", again.Request.WorkflowUrl)
	}

	// Update state and backend id.
	if err := db.UpdateRunState(id, wes.RUNNING); err != nil {
		t.Fatalf("UpdateRunState: %v", err)
	}
	if err := db.SetBackendID(id, "tes-task-42"); err != nil {
		t.Fatalf("SetBackendID: %v", err)
	}
	got, _ = db.GetRun(id)
	if got.State != wes.RUNNING || got.BackendID != "tes-task-42" {
		t.Fatalf("state/backend = %q/%q, want RUNNING/tes-task-42", got.State, got.BackendID)
	}
}

func TestMemoryErrors(t *testing.T) {
	db := NewMemory()
	_ = db.Connect()

	if _, err := db.GetRun("missing"); err == nil {
		t.Fatal("expected GetRun error for missing id")
	}
	if err := db.UpdateRunState("missing", wes.RUNNING); err == nil {
		t.Fatal("expected UpdateRunState error for missing id")
	}
	if err := db.SetBackendID("missing", "t1"); err == nil {
		t.Fatal("expected SetBackendID error for missing id")
	}
}

func TestMemoryListActiveAndAll(t *testing.T) {
	db := NewMemory()
	_ = db.Connect()

	r1, _ := db.AddRun(wes.RunRequest{WorkflowType: "CWL", WorkflowUrl: "a.cwl"}, "nextflow")
	r2, _ := db.AddRun(wes.RunRequest{WorkflowType: "CWL", WorkflowUrl: "b.cwl"}, "nextflow")
	_ = db.UpdateRunState(r2, wes.COMPLETE)

	active, err := db.ListActiveRuns()
	if err != nil {
		t.Fatalf("ListActiveRuns: %v", err)
	}
	if len(active) != 1 || active[0].ID != r1 {
		t.Fatalf("ListActiveRuns = %+v, want only %s", active, r1)
	}

	all, err := db.ListAll()
	if err != nil {
		t.Fatalf("ListAll: %v", err)
	}
	if len(all) != 2 {
		t.Fatalf("ListAll = %d runs, want 2", len(all))
	}
}

func TestMemoryConcurrent(t *testing.T) {
	db := NewMemory()
	_ = db.Connect()

	const n = 100
	done := make(chan struct{})
	for i := 0; i < n; i++ {
		go func() {
			defer func() { done <- struct{}{} }()
			id, err := db.AddRun(wes.RunRequest{WorkflowType: "CWL", WorkflowUrl: "w.cwl"}, "nextflow")
			if err != nil {
				return
			}
			if _, err := db.GetRun(id); err != nil {
				t.Errorf("GetRun: %v", err)
			}
		}()
	}
	for i := 0; i < n; i++ {
		<-done
	}
}
