package dbi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/calypr/turbine/apigen/server/wes"
	"github.com/jackc/pgx/v5"
)

// postgres is a Postgres implementation of Database.
//
// Each WES run is one row in the `runs` table. The WES RunRequest, the
// top-level Log, and the per-task logs are opaque JSON documents (request,
// log, and task_logs columns) — matching how the public WES API treats them,
// and avoiding drift between the schema and the generated WES types. The
// server-tracked fields (state, backend id, output dir, engine name) are plain
// columns so the watcher can update them without touching the documents.
// Connect creates the tables (idempotently) so no separate migration step is
// needed:
//
//	CREATE TABLE runs (
//	    id          TEXT PRIMARY KEY,
//	    engine_name TEXT NOT NULL,
//	    state       TEXT NOT NULL,
//	    backend_id  TEXT NOT NULL DEFAULT '',
//	    output_dir  TEXT NOT NULL DEFAULT '',
//	    request     JSONB NOT NULL,
//	    log         JSONB,
//	    task_logs   JSONB
//	);
//
// Values returned by GetRun/ListAll are detached from the row, so callers
// cannot mutate stored state (the same guarantee the in-memory impl makes).
type postgres struct {
	dsn       string
	conn      *pgx.Conn
	connected bool
}

// NewPostgres returns a new Postgres Database bound to dsn (a standard Postgres
// connection string, e.g. "postgres://user:pass@host:5432/turbine?sslmode=disable").
// Call Connect before use.
func NewPostgres(dsn string) Database {
	return &postgres{conn: nil, connected: false, dsn: dsn}
}

// Connect opens the connection to the database and verifies reachability. It
// also creates the tables the implementation needs (idempotently), so the
// database needs no separate migration step.
func (p *postgres) Connect() error {
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, p.dsn)
	if err != nil {
		return fmt.Errorf("dbi: connect: %w", err)
	}
	if err := conn.Ping(ctx); err != nil {
		conn.Close(ctx)
		return fmt.Errorf("dbi: ping: %w", err)
	}
	// Create the tables the implementation relies on. Each statement runs
	// separately (pgx's extended protocol rejects multi-statement queries);
	// all are idempotent, so Connect is safe to call against an existing
	// database.
	for _, ddl := range schemaDDL {
		if _, err := conn.Exec(ctx, ddl); err != nil {
			conn.Close(ctx)
			return fmt.Errorf("dbi: create schema: %w", err)
		}
	}
	p.conn = conn
	p.connected = true
	return nil
}

// schemaDDL is the table layout the implementation relies on, as a list of
// idempotent DDL/seed statements.
var schemaDDL = []string{
	`CREATE TABLE IF NOT EXISTS runs (
	    id          TEXT PRIMARY KEY,
	    engine_name TEXT NOT NULL,
	    state       TEXT NOT NULL,
	    backend_id  TEXT NOT NULL DEFAULT '',
	    output_dir  TEXT NOT NULL DEFAULT '',
	    request     JSONB NOT NULL,
	    log         JSONB,
	    task_logs   JSONB
	)`,
	`CREATE TABLE IF NOT EXISTS id_counter (
	    id         INT PRIMARY KEY,
	    next_value BIGINT NOT NULL DEFAULT 0
	)`,
	`INSERT INTO id_counter (id, next_value) VALUES (0, 0) ON CONFLICT (id) DO NOTHING`,
}

// Close releases the connection. Safe to call multiple times.
func (p *postgres) Close() error {
	if p.conn == nil {
		return nil
	}
	err := p.conn.Close(context.Background())
	p.conn = nil
	p.connected = false
	return err
}

func (p *postgres) checkConnected() error {
	if !p.connected || p.conn == nil {
		return ErrNotConnected
	}
	return nil
}

// findErr wraps pgx.ErrNoRows with ErrNotFound for a failed run lookup.
func findErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	return err
}

// AddRun inserts a new run in the INITIALIZING state and returns its id.
func (p *postgres) AddRun(req wes.RunRequest, engineName string) (string, error) {
	if err := p.checkConnected(); err != nil {
		return "", err
	}
	id, err := nextID(p.conn)
	if err != nil {
		return "", err
	}
	raw, err := json.Marshal(req)
	if err != nil {
		return "", fmt.Errorf("dbi: encode request: %w", err)
	}
	ctx := context.Background()
	_, err = p.conn.Exec(ctx,
		`INSERT INTO runs (id, engine_name, state, request)
		 VALUES ($1, $2, $3, $4)`,
		id, engineName, string(wes.INITIALIZING), raw)
	if err != nil {
		return "", fmt.Errorf("dbi: insert run: %w", err)
	}
	return id, nil
}

// UpdateRunState sets the WES state for id. It returns an error if no run
// exists for id.
func (p *postgres) UpdateRunState(id string, state wes.State) error {
	if err := p.checkConnected(); err != nil {
		return err
	}
	tag, err := p.conn.Exec(context.Background(),
		`UPDATE runs SET state = $2 WHERE id = $1`,
		id, string(state))
	if err != nil {
		return fmt.Errorf("dbi: update state: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// SetBackendID records the runner's backend identifier for id.
func (p *postgres) SetBackendID(id string, backendID string) error {
	if err := p.checkConnected(); err != nil {
		return err
	}
	tag, err := p.conn.Exec(context.Background(),
		`UPDATE runs SET backend_id = $2 WHERE id = $1`,
		id, backendID)
	if err != nil {
		return fmt.Errorf("dbi: set backend id: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// SetOutputDir records the s3:// output destination for id.
func (p *postgres) SetOutputDir(id string, dir string) error {
	if err := p.checkConnected(); err != nil {
		return err
	}
	tag, err := p.conn.Exec(context.Background(),
		`UPDATE runs SET output_dir = $2 WHERE id = $1`,
		id, dir)
	if err != nil {
		return fmt.Errorf("dbi: set output dir: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// SetLog records the run's top-level log and per-task logs for id.
func (p *postgres) SetLog(id string, log wes.Log, tasks []wes.TaskLog) error {
	if err := p.checkConnected(); err != nil {
		return err
	}
	logRaw, err := json.Marshal(log)
	if err != nil {
		return fmt.Errorf("dbi: encode log: %w", err)
	}
	var tasksRaw any
	if tasks != nil {
		tasksRaw, err = json.Marshal(tasks)
		if err != nil {
			return fmt.Errorf("dbi: encode task logs: %w", err)
		}
	}
	tag, err := p.conn.Exec(context.Background(),
		`UPDATE runs SET log = $2, task_logs = $3 WHERE id = $1`,
		id, logRaw, tasksRaw)
	if err != nil {
		return fmt.Errorf("dbi: set log: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// GetRun returns the record for id, or an error if it does not exist.
func (p *postgres) GetRun(id string) (RunRecord, error) {
	if err := p.checkConnected(); err != nil {
		return RunRecord{}, err
	}
	rec, err := scanRun(p.conn.QueryRow(context.Background(),
		`SELECT id, engine_name, state, backend_id, output_dir, request, log, task_logs
		 FROM runs WHERE id = $1`,
		id))
	if err != nil {
		return RunRecord{}, findErr(err)
	}
	return rec, nil
}

// ListActiveRuns returns all runs whose state is not terminal.
func (p *postgres) ListActiveRuns() ([]RunRecord, error) {
	if err := p.checkConnected(); err != nil {
		return nil, err
	}
	return listRuns(p.conn,
		`SELECT id, engine_name, state, backend_id, output_dir, request, log, task_logs
		 FROM runs
		 WHERE state NOT IN ($1, $2, $3, $4, $5)
		 ORDER BY id`,
		string(wes.COMPLETE), string(wes.EXECUTORERROR), string(wes.SYSTEMERROR),
		string(wes.CANCELED), string(wes.PREEMPTED))
}

// ListAll returns every stored run.
func (p *postgres) ListAll() ([]RunRecord, error) {
	if err := p.checkConnected(); err != nil {
		return nil, err
	}
	return listRuns(p.conn,
		`SELECT id, engine_name, state, backend_id, output_dir, request, log, task_logs
		 FROM runs ORDER BY id`)
}

// scanRun decodes a single runs row into a RunRecord.
func scanRun(row pgx.Row) (RunRecord, error) {
	var rec RunRecord
	var requestRaw, logRaw, tasksRaw []byte
	err := row.Scan(
		&rec.ID, &rec.EngineName, &rec.State, &rec.BackendID, &rec.OutputDir,
		&requestRaw, &logRaw, &tasksRaw)
	if err != nil {
		return RunRecord{}, err
	}
	if err := decodeRun(&rec, requestRaw, logRaw, tasksRaw); err != nil {
		return RunRecord{}, err
	}
	return rec, nil
}

// listRuns runs a list query and decodes every row.
func listRuns(conn *pgx.Conn, query string, args ...any) ([]RunRecord, error) {
	rows, err := conn.Query(context.Background(), query, args...)
	if err != nil {
		return nil, fmt.Errorf("dbi: list runs: %w", err)
	}
	defer rows.Close()

	out := make([]RunRecord, 0)
	for rows.Next() {
		var rec RunRecord
		var requestRaw, logRaw, tasksRaw []byte
		if err := rows.Scan(
			&rec.ID, &rec.EngineName, &rec.State, &rec.BackendID, &rec.OutputDir,
			&requestRaw, &logRaw, &tasksRaw); err != nil {
			return nil, fmt.Errorf("dbi: scan run: %w", err)
		}
		if err := decodeRun(&rec, requestRaw, logRaw, tasksRaw); err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("dbi: iterate runs: %w", err)
	}
	return out, nil
}

// decodeRun unmarshals the JSON documents into rec. Empty/nil documents leave
// the corresponding fields at their zero values.
func decodeRun(rec *RunRecord, requestRaw, logRaw, tasksRaw []byte) error {
	if len(requestRaw) > 0 {
		if err := json.Unmarshal(requestRaw, &rec.Request); err != nil {
			return fmt.Errorf("dbi: decode request %s: %w", rec.ID, err)
		}
	}
	if len(logRaw) > 0 {
		if err := json.Unmarshal(logRaw, &rec.RunLog); err != nil {
			return fmt.Errorf("dbi: decode log %s: %w", rec.ID, err)
		}
	}
	if len(tasksRaw) > 0 {
		if err := json.Unmarshal(tasksRaw, &rec.TaskLogs); err != nil {
			return fmt.Errorf("dbi: decode task logs %s: %w", rec.ID, err)
		}
	}
	return nil
}

// nextID atomically allocates the next "run-N" id from the shared id_counter
// table (seeded by Connect), so concurrent Turbine processes share one
// monotonic counter. The memory impl uses "run-N" too, so the schemes stay
// interchangeable.
func nextID(conn *pgx.Conn) (string, error) {
	var n int64
	err := conn.QueryRow(context.Background(),
		`UPDATE id_counter SET next_value = next_value + 1 WHERE id = 0 RETURNING next_value`).
		Scan(&n)
	if err != nil {
		return "", fmt.Errorf("dbi: allocate id: %w", err)
	}
	return fmt.Sprintf("run-%d", n), nil
}
