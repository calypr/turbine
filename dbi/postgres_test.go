package dbi

import (
	"context"
	"os"
	"testing"

	"github.com/calypr/turbine/apigen/server/wes"
	"github.com/calypr/turbine/config"
)

// postgresTestDB returns a connected Postgres Database for integration tests.
// It skips the test when TURBINE_TEST_PG_DSN is not set, so `go test ./...`
// stays green on machines without a Postgres server. To run against a real
// database, export a DSN pointing at a scratch schema, e.g.:
//
//	TURBINE_TEST_PG_DSN=postgres://user:pass@localhost:5432/turbine_test?sslmode=disable \
//	    go test -run TestPostgres ./dbi/
func postgresTestDB(t *testing.T) Database {
	t.Helper()
	dsn := os.Getenv("TURBINE_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("set TURBINE_TEST_PG_DSN to run Postgres integration tests")
	}
	db := NewPostgres(dsn)
	if err := db.Connect(); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	return db
}

// truncate runs is a helper to keep integration tests isolated from each other.
func truncateRuns(t *testing.T, db Database) {
	t.Helper()
	pg, ok := db.(*postgres)
	if !ok {
		t.Fatal("expected *postgres")
	}
	if _, err := pg.conn.Exec(context.Background(), `DELETE FROM runs`); err != nil {
		t.Fatalf("DELETE runs: %v", err)
	}
}

// TestPostgresIDSequence verifies the first allocated id is "run-1" (matching
// the in-memory store) and that ids increase monotonically. It resets the
// counter first so the assertion is independent of other tests.
func TestPostgresIDSequence(t *testing.T) {
	db := postgresTestDB(t)
	truncateRuns(t, db)
	pg := db.(*postgres)
	if _, err := pg.conn.Exec(context.Background(),
		`UPDATE id_counter SET next_value = 0 WHERE id = 0`); err != nil {
		t.Fatalf("reset id_counter: %v", err)
	}

	req := wes.RunRequest{WorkflowType: "CWL", WorkflowUrl: "w.cwl"}
	first, err := db.AddRun(req, "nextflow")
	if err != nil {
		t.Fatalf("AddRun: %v", err)
	}
	if first != "run-1" {
		t.Fatalf("first id = %q, want run-1", first)
	}
	second, err := db.AddRun(req, "nextflow")
	if err != nil {
		t.Fatalf("AddRun: %v", err)
	}
	if second != "run-2" {
		t.Fatalf("second id = %q, want run-2", second)
	}
}

func TestPostgresAddGetUpdate(t *testing.T) {
	db := postgresTestDB(t)
	truncateRuns(t, db)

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
	if id == "" {
		t.Fatal("AddRun returned empty id")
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

	if err := db.UpdateRunState(id, wes.RUNNING); err != nil {
		t.Fatalf("UpdateRunState: %v", err)
	}
	if err := db.SetBackendID(id, "tes-task-42"); err != nil {
		t.Fatalf("SetBackendID: %v", err)
	}
	if err := db.SetOutputDir(id, "s3://bucket/runs/"+id+"/"); err != nil {
		t.Fatalf("SetOutputDir: %v", err)
	}
	got, _ = db.GetRun(id)
	if got.State != wes.RUNNING || got.BackendID != "tes-task-42" || got.OutputDir == "" {
		t.Fatalf("state/backend/output = %q/%q/%q, want RUNNING/tes-task-42/non-empty", got.State, got.BackendID, got.OutputDir)
	}
}

func TestPostgresSetLogRoundTrip(t *testing.T) {
	db := postgresTestDB(t)
	truncateRuns(t, db)

	id, err := db.AddRun(wes.RunRequest{WorkflowType: "CWL", WorkflowUrl: "a.cwl"}, "nextflow")
	if err != nil {
		t.Fatalf("AddRun: %v", err)
	}

	stdout := "s3://funnel/runs/" + id + "/stdout.log"
	stderr := "s3://funnel/runs/" + id + "/stderr.log"
	exitCode := int32(0)
	name := "nextflow-manager"
	log := wes.Log{
		Name:     &name,
		Stdout:   &stdout,
		Stderr:   &stderr,
		ExitCode: &exitCode,
	}
	tasks := []wes.TaskLog{
		{Id: "nested-1", Name: "CHECKSUM", Stdout: &stdout, Stderr: &stderr},
	}

	if err := db.SetLog(id, log, tasks); err != nil {
		t.Fatalf("SetLog: %v", err)
	}

	got, err := db.GetRun(id)
	if err != nil {
		t.Fatalf("GetRun: %v", err)
	}
	if got.RunLog.Stdout == nil || *got.RunLog.Stdout != stdout {
		t.Errorf("RunLog.Stdout = %v, want %q", got.RunLog.Stdout, stdout)
	}
	if len(got.TaskLogs) != 1 || got.TaskLogs[0].Id != "nested-1" {
		t.Errorf("TaskLogs = %+v, want 1 task with id nested-1", got.TaskLogs)
	}
}

func TestPostgresErrors(t *testing.T) {
	db := postgresTestDB(t)
	truncateRuns(t, db)

	if _, err := db.GetRun("definitely-missing-run-id"); err == nil {
		t.Fatal("expected GetRun error for missing id")
	}
	if err := db.UpdateRunState("definitely-missing-run-id", wes.RUNNING); err == nil {
		t.Fatal("expected UpdateRunState error for missing id")
	}
	if err := db.SetBackendID("definitely-missing-run-id", "t1"); err == nil {
		t.Fatal("expected SetBackendID error for missing id")
	}
	if err := db.SetOutputDir("definitely-missing-run-id", "s3://b/r/"); err == nil {
		t.Fatal("expected SetOutputDir error for missing id")
	}
	if err := db.SetLog("definitely-missing-run-id", wes.Log{}, nil); err == nil {
		t.Fatal("expected SetLog error for missing id")
	}
}

func TestPostgresListActiveAndAll(t *testing.T) {
	db := postgresTestDB(t)
	truncateRuns(t, db)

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

// TestStartDatabaseSelectsPostgres verifies that a configured postgres block
// routes to the Postgres backend (and that a bad DSN surfaces a connect error,
// not a nil backend or the memory fallback).
func TestStartDatabaseSelectsPostgres(t *testing.T) {
	db, err := StartDatabase(config.DatabaseConfig{
		Postgres: &config.PostgresConfig{DSN: "postgres://unused@localhost:1/none"},
	})
	if err == nil {
		t.Fatal("expected a connection error for an unreachable DSN")
	}
	if db == nil {
		t.Fatal("expected a non-nil backend with a connection error")
	}
	if _, ok := db.(*postgres); !ok {
		t.Fatalf("expected *postgres, got %T", db)
	}
}

// TestStartDatabaseMemoryFallback verifies the memory backend is still chosen
// when only database.memory is configured.
func TestStartDatabaseMemoryBackend(t *testing.T) {
	db, err := StartDatabase(config.DatabaseConfig{Memory: &config.MemoryConfig{}})
	if err != nil {
		t.Fatalf("StartDatabase(memory): %v", err)
	}
	if _, ok := db.(*memory); !ok {
		t.Fatalf("expected *memory, got %T", db)
	}
}

func TestPostgresNotConnected(t *testing.T) {
	db := NewPostgres("postgres://unused@localhost:1/none")
	if _, err := db.AddRun(wes.RunRequest{WorkflowType: "CWL"}, "nextflow"); err == nil {
		t.Fatal("expected error before Connect")
	}
	if _, err := db.GetRun("x"); err == nil {
		t.Fatal("expected GetRun error before Connect")
	}
	if _, err := db.ListAll(); err == nil {
		t.Fatal("expected ListAll error before Connect")
	}
	if err := db.UpdateRunState("x", wes.RUNNING); err == nil {
		t.Fatal("expected UpdateRunState error before Connect")
	}
}
