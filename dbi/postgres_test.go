package dbi

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/calypr/turbine/apigen/server/wes"
	"github.com/calypr/turbine/config"
	"github.com/google/go-cmp/cmp"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3/lock"
)

// strPtr returns a pointer to a copy of v, for building the WES structs whose
// optional fields are pointers.
func strPtr(v string) *string { return &v }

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
	t.Cleanup(func() {
		if err := db.(*postgres).Close(); err != nil {
			t.Errorf("close Postgres: %v", err)
		}
	})
	return db
}

// execPostgres runs a statement against the test database. It exists so the tests
// can reset state in ways the Database interface deliberately does not expose.
func execPostgres(t *testing.T, db Database, query string) {
	t.Helper()
	pg, ok := db.(*postgres)
	if !ok {
		t.Fatal("expected *postgres")
	}
	if _, err := pg.sqlDB.Exec(query); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
}

// truncateRuns is a helper to keep integration tests isolated from each other.
// CASCADE also clears the run_logs and task_logs rows that reference the runs.
func truncateRuns(t *testing.T, db Database) {
	t.Helper()
	execPostgres(t, db, `TRUNCATE runs CASCADE`)
}

// TestPostgresIDSequence verifies the first allocated id is "run-1" (matching
// the in-memory store) and that ids increase monotonically. It resets the
// sequence first so the assertion is independent of other tests.
func TestPostgresIDSequence(t *testing.T) {
	db := postgresTestDB(t)
	truncateRuns(t, db)
	execPostgres(t, db, `ALTER SEQUENCE run_id_seq RESTART WITH 1`)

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

// TestPostgresRequestRoundTrip checks that every wes.RunRequest field survives a
// write/read cycle, including the optional ones the schema stores as separate
// columns and the maps it stores as JSONB. A field left nil must come back nil,
// not as an empty map or a zero value.
func TestPostgresRequestRoundTrip(t *testing.T) {
	db := postgresTestDB(t)
	truncateRuns(t, db)

	params := map[string]interface{}{"input": "s3://b/in.bam", "threads": float64(4)}
	tags := map[string]string{"project": "test", "owner": "qa"}
	engineParams := map[string]string{"nextflow.config": "process.cpus = 4"}
	req := wes.RunRequest{
		WorkflowUrl:              "s3://b/wf/main.nf",
		WorkflowType:             "WDL",
		WorkflowTypeVersion:      "1.1",
		WorkflowEngine:           strPtr("nextflow"),
		WorkflowEngineVersion:    strPtr("24.10.1"),
		WorkflowParams:           &params,
		Tags:                     &tags,
		WorkflowEngineParameters: &engineParams,
	}

	id, err := db.AddRun(req, "nextflow")
	if err != nil {
		t.Fatalf("AddRun: %v", err)
	}
	got, err := db.GetRun(id)
	if err != nil {
		t.Fatalf("GetRun: %v", err)
	}
	if diff := cmp.Diff(req, got.Request); diff != "" {
		t.Errorf("Request round-trip mismatch (-want +got):\n%s", diff)
	}

	// A request with only the required fields must round-trip with the optional
	// ones nil, not as empty strings or empty maps.
	minimal := wes.RunRequest{WorkflowUrl: "w.cwl", WorkflowType: "CWL"}
	minID, err := db.AddRun(minimal, "echo")
	if err != nil {
		t.Fatalf("AddRun(minimal): %v", err)
	}
	gotMin, err := db.GetRun(minID)
	if err != nil {
		t.Fatalf("GetRun(minimal): %v", err)
	}
	if diff := cmp.Diff(minimal, gotMin.Request); diff != "" {
		t.Errorf("minimal Request round-trip mismatch (-want +got):\n%s", diff)
	}
}

// TestPostgresLogRoundTrip checks the wes.Log fields the schema stores in columns
// and as JSONB, and that a second SetLog fully replaces the first: fields set by
// the earlier call and left nil by the later one must read back as nil.
func TestPostgresLogRoundTrip(t *testing.T) {
	db := postgresTestDB(t)
	truncateRuns(t, db)

	id, err := db.AddRun(wes.RunRequest{WorkflowType: "CWL", WorkflowUrl: "a.cwl"}, "nextflow")
	if err != nil {
		t.Fatalf("AddRun: %v", err)
	}

	start := "2026-01-01T00:00:00Z"
	end := "2026-01-01T00:05:00Z"
	exit := int32(7)
	full := wes.Log{
		Name:       strPtr("nextflow-manager"),
		Cmd:        &[]string{"nextflow", "run", "main.nf"},
		StartTime:  &start,
		EndTime:    &end,
		Stdout:     strPtr("s3://funnel/stdout.log"),
		Stderr:     strPtr("s3://funnel/stderr.log"),
		ExitCode:   &exit,
		SystemLogs: &[]string{"wrote 3 files"},
	}
	if err := db.SetLog(id, full, nil); err != nil {
		t.Fatalf("SetLog: %v", err)
	}
	got, err := db.GetRun(id)
	if err != nil {
		t.Fatalf("GetRun: %v", err)
	}
	if diff := cmp.Diff(full, got.RunLog); diff != "" {
		t.Errorf("Log round-trip mismatch (-want +got):\n%s", diff)
	}

	// Overwrite with a sparser log: nothing from the first call may survive.
	sparse := wes.Log{Stdout: strPtr("s3://funnel/second.log")}
	if err := db.SetLog(id, sparse, nil); err != nil {
		t.Fatalf("SetLog(overwrite): %v", err)
	}
	got, err = db.GetRun(id)
	if err != nil {
		t.Fatalf("GetRun: %v", err)
	}
	if diff := cmp.Diff(sparse, got.RunLog); diff != "" {
		t.Errorf("Log overwrite mismatch (-want +got):\n%s", diff)
	}

	// An empty (but non-nil) Log must come back as an empty Log, and a run that
	// never had SetLog called must have no log at all.
	if err := db.SetLog(id, wes.Log{}, nil); err != nil {
		t.Fatalf("SetLog(empty): %v", err)
	}
	got, err = db.GetRun(id)
	if err != nil {
		t.Fatalf("GetRun: %v", err)
	}
	if diff := cmp.Diff(wes.Log{}, got.RunLog); diff != "" {
		t.Errorf("empty Log mismatch (-want +got):\n%s", diff)
	}
	if got.TaskLogs != nil {
		t.Errorf("TaskLogs = %+v, want nil", got.TaskLogs)
	}
}

// TestPostgresTaskLogOrder verifies the task_logs rows come back in the order they
// were written — the WES task_logs field is an ordered array, so the schema keeps
// an explicit position column rather than relying on storage order.
func TestPostgresTaskLogOrder(t *testing.T) {
	db := postgresTestDB(t)
	truncateRuns(t, db)

	id, err := db.AddRun(wes.RunRequest{WorkflowType: "CWL", WorkflowUrl: "a.cwl"}, "nextflow")
	if err != nil {
		t.Fatalf("AddRun: %v", err)
	}
	tasks := []wes.TaskLog{
		{Id: "task-a", Name: "ALPHA"},
		{Id: "task-b", Name: "BETA"},
		{Id: "task-c", Name: "GAMMA", TesUri: strPtr("http://funnel:8000/tes/v1/tasks/task-c")},
	}
	if err := db.SetLog(id, wes.Log{}, tasks); err != nil {
		t.Fatalf("SetLog: %v", err)
	}

	got, err := db.GetRun(id)
	if err != nil {
		t.Fatalf("GetRun: %v", err)
	}
	if diff := cmp.Diff(tasks, got.TaskLogs); diff != "" {
		t.Errorf("TaskLogs mismatch (-want +got):\n%s", diff)
	}

	// Rewriting with fewer tasks must drop the leftovers, not append to them.
	if err := db.SetLog(id, wes.Log{}, tasks[:1]); err != nil {
		t.Fatalf("SetLog(shrink): %v", err)
	}
	got, err = db.GetRun(id)
	if err != nil {
		t.Fatalf("GetRun: %v", err)
	}
	if len(got.TaskLogs) != 1 || got.TaskLogs[0].Id != "task-a" {
		t.Fatalf("TaskLogs after shrink = %+v, want only task-a", got.TaskLogs)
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

func TestPostgresDispatchClaimHasOneWinner(t *testing.T) {
	db := postgresTestDB(t)
	truncateRuns(t, db)
	id, err := db.AddRun(wes.RunRequest{WorkflowUrl: "workflow.nf"}, "nextflow")
	if err != nil {
		t.Fatal(err)
	}
	other := postgresTestDB(t)

	start := make(chan struct{})
	winners := make(chan string, 8)
	var calls sync.WaitGroup
	for i := range 8 {
		store := db
		if i%2 == 1 {
			store = other
		}
		calls.Go(func() {
			<-start
			token := fmt.Sprintf("dispatch-%d", i)
			ok, err := store.ClaimDispatch(id, token, time.Now())
			if err != nil {
				t.Errorf("claim: %v", err)
			}
			if ok {
				winners <- token
			}
		})
	}
	close(start)
	calls.Wait()
	if got := len(winners); got != 1 {
		t.Fatalf("claim winners = %d, want 1", got)
	}
	token := <-winners
	rec, err := other.GetRun(id)
	if err != nil || rec.DispatchToken != token || rec.DispatchStartedAt == nil {
		t.Fatalf("other connection could not recover the winning claim: %+v, %v", rec, err)
	}
	if err := other.SetBackendID(id, "task-1"); err != nil {
		t.Fatal(err)
	}
	if ok, err := db.FailDispatch(id, token); ok || err != nil {
		t.Fatalf("failed an already recovered submission: %t, %v", ok, err)
	}
}

func TestPostgresListRunStatusesBeyondBindLimit(t *testing.T) {
	db := postgresTestDB(t)
	truncateRuns(t, db)
	execPostgres(t, db, `INSERT INTO runs (id, engine_name, state, workflow_url, workflow_type, workflow_type_version)
		SELECT 'bulk-' || i, 'nextflow', 'COMPLETE', 'wf.nf', 'nextflow', '1'
		FROM generate_series(1, 65536) AS i`)
	statuses, err := db.ListRunStatuses()
	if err != nil {
		t.Fatal(err)
	}
	if len(statuses) != 65536 {
		t.Fatalf("got %d statuses, want 65536", len(statuses))
	}
	if state := statuses[len(statuses)-1].State; state == nil || *state != wes.COMPLETE {
		t.Fatalf("unexpected state value: %v", state)
	}
}

func TestPostgresMigrationsWaitForAnotherInstance(t *testing.T) {
	admin := postgresTestDB(t).(*postgres)
	execPostgres(t, admin, "CREATE SCHEMA turbine_migration_lock_test")
	defer execPostgres(t, admin, "DROP SCHEMA turbine_migration_lock_test CASCADE")

	cfg, err := pgx.ParseConfig(admin.dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.RuntimeParams["search_path"] = "turbine_migration_lock_test"
	migrating := stdlib.OpenDB(*cfg)
	defer migrating.Close()

	ctx := t.Context()
	holder, err := admin.sqlDB.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer holder.Close()
	if _, err := holder.ExecContext(ctx, "SELECT pg_advisory_lock($1)", lock.DefaultLockID); err != nil {
		t.Fatal(err)
	}
	blocked, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	if err := runMigrations(blocked, migrating); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected migration to wait for the other instance, got %v", err)
	}
	if _, err := holder.ExecContext(ctx, "SELECT pg_advisory_unlock($1)", lock.DefaultLockID); err != nil {
		t.Fatal(err)
	}
	if err := runMigrations(ctx, migrating); err != nil {
		t.Fatalf("migrate after lock released: %v", err)
	}
	if _, err := migrating.ExecContext(ctx, "SELECT dispatch_token FROM runs LIMIT 1"); err != nil {
		t.Fatalf("expected both migrations to apply: %v", err)
	}
}
