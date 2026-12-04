package dbi

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"time"

	"entgo.io/ent/dialect"
	entsql "entgo.io/ent/dialect/sql"
	"github.com/calypr/turbine/apigen/server/wes"
	"github.com/calypr/turbine/dbi/ent"
	"github.com/calypr/turbine/dbi/ent/predicate"
	"github.com/calypr/turbine/dbi/ent/run"
	"github.com/calypr/turbine/dbi/ent/runlog"
	"github.com/calypr/turbine/dbi/ent/tasklog"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/lock"
)

// migrationsFS holds the versioned SQL migrations applied by Connect. Goose owns
// DDL here: ent's own auto-migration is deliberately not used, so dbi/migrations
// is the only place schema changes land.
//
//go:embed migrations/*.sql
var migrationsFS embed.FS

// postgres is the Postgres implementation of Database, built on the generated ent
// client (dbi/ent) over the pgx driver.
//
// The schema is fully normalized: one row per run in `runs` (the watcher-tracked
// state plus the wes.RunRequest, one column per scalar, with JSONB only for the
// maps the WES schema defines as arbitrary), a 1:1 `run_logs` row for the wes.Log,
// and one `task_logs` row per entry of the WES task_logs array, ordered by
// `position`.
//
// ent materializes fresh structs for every query, so the guarantee that values
// returned by GetRun/ListAll are detached from stored state — which the in-memory
// impl maintains by hand — is structural here.
//
// ent speaks database/sql, so pgx is bridged through pgx/v5/stdlib. That also
// replaces the single connection the hand-written implementation used with a real
// pool, so concurrent requests and the watcher no longer serialize on one
// connection.
type postgres struct {
	dsn       string
	sqlDB     *sql.DB
	client    *ent.Client
	connected bool
}

// NewPostgres returns a new Postgres Database bound to dsn (a standard Postgres
// connection string, e.g. "postgres://user:pass@host:5432/turbine?sslmode=disable").
// Call Connect before use.
func NewPostgres(dsn string) Database {
	return &postgres{dsn: dsn}
}

// Connect opens the connection pool, applies pending SQL migrations, and builds
// the ent client.
//
// Migrations run here rather than in a separate step so Turbine can be pointed at
// an empty database and just work, which is what the test harness and CI rely on.
// Goose takes a session lock while migrating, so instances starting concurrently
// are safe.
func (p *postgres) Connect() error {
	ctx := context.Background()

	connCfg, err := pgx.ParseConfig(p.dsn)
	if err != nil {
		return fmt.Errorf("dbi: parse dsn: %w", err)
	}
	sqlDB := stdlib.OpenDB(*connCfg)
	if err := sqlDB.PingContext(ctx); err != nil {
		sqlDB.Close()
		return fmt.Errorf("dbi: ping: %w", err)
	}
	if err := runMigrations(ctx, sqlDB); err != nil {
		sqlDB.Close()
		return err
	}

	p.sqlDB = sqlDB
	p.client = ent.NewClient(ent.Driver(entsql.OpenDB(dialect.Postgres, sqlDB)))
	p.connected = true
	return nil
}

// runMigrations applies the embedded goose migrations against db.
func runMigrations(ctx context.Context, db *sql.DB) error {
	sfs, err := fs.Sub(migrationsFS, "migrations")
	if err != nil {
		return fmt.Errorf("dbi: migrations: %w", err)
	}
	locker, err := lock.NewPostgresSessionLocker()
	if err != nil {
		return fmt.Errorf("dbi: migration lock: %w", err)
	}
	provider, err := goose.NewProvider(goose.DialectPostgres, db, sfs,
		goose.WithSessionLocker(locker),
		// Keep goose's output out of Turbine's slog stream; failures are returned
		// and surfaced by the caller.
		goose.WithLogger(goose.NopLogger()),
	)
	if err != nil {
		return fmt.Errorf("dbi: migrations: %w", err)
	}
	if _, err := provider.Up(ctx); err != nil {
		return fmt.Errorf("dbi: migrate: %w", err)
	}
	return nil
}

// Close releases the connection pool. Safe to call multiple times.
func (p *postgres) Close() error {
	p.client = nil
	if p.sqlDB == nil {
		return nil
	}
	err := p.sqlDB.Close()
	p.sqlDB = nil
	p.connected = false
	return err
}

func (p *postgres) checkConnected() error {
	if !p.connected || p.client == nil {
		return ErrNotConnected
	}
	return nil
}

// notFoundErr maps ent's and database/sql's "no such row" sentinels onto
// ErrNotFound and passes everything else through unchanged.
func notFoundErr(err error) error {
	switch {
	case err == nil:
		return nil
	case ent.IsNotFound(err), errors.Is(err, sql.ErrNoRows):
		return ErrNotFound
	default:
		return err
	}
}

// terminalStates returns the terminal WES states as strings, for the
// ListActiveRuns filter. Kept in sync with IsTerminalState.
func terminalStates() []string {
	return []string{
		string(wes.COMPLETE),
		string(wes.EXECUTORERROR),
		string(wes.SYSTEMERROR),
		string(wes.CANCELED),
		string(wes.PREEMPTED),
	}
}

// AddRun inserts a new run in the INITIALIZING state and returns its id.
func (p *postgres) AddRun(req wes.RunRequest, engineName string) (string, error) {
	if err := p.checkConnected(); err != nil {
		return "", err
	}
	ctx := context.Background()

	id, err := p.nextID(ctx)
	if err != nil {
		return "", err
	}
	created, err := p.client.Run.Create().
		SetID(id).
		SetEngineName(engineName).
		SetState(string(wes.INITIALIZING)).
		SetWorkflowURL(req.WorkflowUrl).
		SetWorkflowType(req.WorkflowType).
		SetWorkflowTypeVersion(req.WorkflowTypeVersion).
		SetNillableWorkflowEngine(req.WorkflowEngine).
		SetNillableWorkflowEngineVersion(req.WorkflowEngineVersion).
		SetWorkflowParams(req.WorkflowParams).
		SetTags(req.Tags).
		SetWorkflowEngineParams(req.WorkflowEngineParameters).
		Save(ctx)
	if err != nil {
		return "", fmt.Errorf("dbi: insert run: %w", err)
	}
	return created.ID, nil
}

// nextID allocates the next "run-N" id from run_id_seq, so concurrent Turbine
// processes share one monotonic counter. The memory impl uses "run-N" too, so the
// schemes stay interchangeable.
//
// Sequence values are not rolled back with their transaction, so a failed insert
// can leave a gap in the numbering. WES run ids are opaque strings and the memory
// impl never reuses an id either, so gaps are legal.
func (p *postgres) nextID(ctx context.Context) (string, error) {
	var n int64
	if err := p.sqlDB.QueryRowContext(ctx, `SELECT nextval('run_id_seq')`).Scan(&n); err != nil {
		return "", fmt.Errorf("dbi: allocate id: %w", err)
	}
	return fmt.Sprintf("run-%d", n), nil
}

// UpdateRunState sets the WES state for id. It returns an error if no run exists
// for id.
func (p *postgres) UpdateRunState(id string, state wes.State) error {
	if err := p.checkConnected(); err != nil {
		return err
	}
	err := p.client.Run.UpdateOneID(id).SetState(string(state)).Exec(context.Background())
	return notFoundErr(err)
}

func (p *postgres) ClaimDispatch(id, token string, startedAt time.Time) (bool, error) {
	if err := p.checkConnected(); err != nil {
		return false, err
	}
	n, err := p.client.Run.Update().Where(
		run.IDEQ(id), run.StateEQ(string(wes.INITIALIZING)), run.BackendIDEQ(""), run.DispatchTokenEQ(""),
	).SetDispatchToken(token).SetDispatchStartedAt(startedAt).Save(context.Background())
	return n == 1, err
}

func (p *postgres) FailDispatch(id, token string) (bool, error) {
	if err := p.checkConnected(); err != nil {
		return false, err
	}
	n, err := p.client.Run.Update().Where(
		run.IDEQ(id), run.StateEQ(string(wes.INITIALIZING)), run.BackendIDEQ(""), run.DispatchTokenEQ(token),
	).SetState(string(wes.SYSTEMERROR)).Save(context.Background())
	return n == 1, err
}

// SetBackendID records the runner's backend identifier for id.
func (p *postgres) SetBackendID(id string, backendID string) error {
	if err := p.checkConnected(); err != nil {
		return err
	}
	err := p.client.Run.UpdateOneID(id).SetBackendID(backendID).Exec(context.Background())
	return notFoundErr(err)
}

// SetOutputDir records the s3:// output destination for id.
func (p *postgres) SetOutputDir(id string, dir string) error {
	if err := p.checkConnected(); err != nil {
		return err
	}
	err := p.client.Run.UpdateOneID(id).SetOutputDir(dir).Exec(context.Background())
	return notFoundErr(err)
}

// SetLog records the run's top-level log and per-task logs for id.
//
// The run_logs row is upserted and the run's task_logs rows are rewritten as a
// unit inside one transaction, so a reader never observes a half-applied log.
func (p *postgres) SetLog(id string, log wes.Log, tasks []wes.TaskLog) error {
	if err := p.checkConnected(); err != nil {
		return err
	}
	ctx := context.Background()

	tx, err := p.client.Tx(ctx)
	if err != nil {
		return fmt.Errorf("dbi: begin: %w", err)
	}
	// Reject an unknown run up front so both log writes below can assume the row
	// exists, instead of translating two different failure modes.
	exists, err := tx.Run.Query().Where(run.IDEQ(id)).Exist(ctx)
	if err != nil {
		return rollback(tx, fmt.Errorf("dbi: check run: %w", err))
	}
	if !exists {
		return rollback(tx, ErrNotFound)
	}
	if err := writeRunLog(ctx, tx, id, log); err != nil {
		return rollback(tx, err)
	}
	if err := writeTaskLogs(ctx, tx, id, tasks); err != nil {
		return rollback(tx, err)
	}
	if err := tx.Commit(); err != nil {
		return notFoundErr(fmt.Errorf("dbi: set log: %w", err))
	}
	return nil
}

// rollback discards tx and returns the original error.
func rollback(tx *ent.Tx, err error) error {
	if err2 := tx.Rollback(); err2 != nil {
		return fmt.Errorf("%w (rollback failed: %v)", err, err2)
	}
	return err
}

// writeRunLog replaces the run's 1:1 run_logs row.
//
// The row is deleted and reinserted rather than updated: SetLog always supplies the
// complete log, and ent's generated setters skip nil instead of clearing, so an
// update would leave fields set by an earlier call behind. Nothing references the
// row by its surrogate id, so replacing it is free.
func writeRunLog(ctx context.Context, tx *ent.Tx, id string, log wes.Log) error {
	if _, err := tx.RunLog.Delete().Where(runlog.HasRunWith(run.IDEQ(id))).Exec(ctx); err != nil {
		return fmt.Errorf("dbi: clear run log: %w", err)
	}
	create := tx.RunLog.Create().SetRunID(id)
	setCreateOptional(create.SetNillableName, log.Name)
	setCreateOptional(create.SetNillableStartTime, log.StartTime)
	setCreateOptional(create.SetNillableEndTime, log.EndTime)
	setCreateOptional(create.SetNillableStdout, log.Stdout)
	setCreateOptional(create.SetNillableStderr, log.Stderr)
	setCreateOptional(create.SetNillableExitCode, log.ExitCode)
	setCreateOptional(create.SetCmd, log.Cmd)
	setCreateOptional(create.SetSystemLogs, log.SystemLogs)
	return notFoundErr(create.Exec(ctx))
}

// writeTaskLogs replaces the run's task_logs rows, recording each entry's
// position in the WES array.
func writeTaskLogs(ctx context.Context, tx *ent.Tx, id string, tasks []wes.TaskLog) error {
	if _, err := tx.TaskLog.Delete().Where(tasklog.HasRunWith(run.IDEQ(id))).Exec(ctx); err != nil {
		return notFoundErr(fmt.Errorf("dbi: clear task logs: %w", err))
	}
	bulk := make([]*ent.TaskLogCreate, 0, len(tasks))
	for i, tl := range tasks {
		create := tx.TaskLog.Create().
			SetPosition(i).
			SetTaskID(tl.Id).
			SetName(tl.Name).
			SetRunID(id)
		setCreateOptional(create.SetNillableStartTime, tl.StartTime)
		setCreateOptional(create.SetNillableEndTime, tl.EndTime)
		setCreateOptional(create.SetNillableStdout, tl.Stdout)
		setCreateOptional(create.SetNillableStderr, tl.Stderr)
		setCreateOptional(create.SetNillableExitCode, tl.ExitCode)
		setCreateOptional(create.SetNillableTesURI, tl.TesUri)
		setCreateOptional(create.SetCmd, tl.Cmd)
		setCreateOptional(create.SetSystemLogs, tl.SystemLogs)
		bulk = append(bulk, create)
	}
	if _, err := tx.TaskLog.CreateBulk(bulk...).Save(ctx); err != nil {
		return notFoundErr(fmt.Errorf("dbi: insert task logs: %w", err))
	}
	return nil
}

// setCreateOptional applies an optional field to a create builder only when value
// is non-nil. Leaving the field unset is how "absent" is recorded: writing an
// explicit SQL NULL would round-trip as a JSON null instead of a Go nil, and ent's
// generated setters skip nil rather than clearing, so this is the one place the
// distinction can be made. The builder's return type is generic so the generated
// fluent setters can be passed directly.
func setCreateOptional[T, R any](set func(*T) R, value *T) {
	if value != nil {
		set(value)
	}
}

// snapshot keeps the run row and its log edges on the same database snapshot.
func (p *postgres) snapshot(ctx context.Context) (*ent.Tx, error) {
	if err := p.checkConnected(); err != nil {
		return nil, err
	}
	return p.client.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
}

func (p *postgres) GetRun(id string) (RunRecord, error) {
	ctx := context.Background()
	tx, err := p.snapshot(ctx)
	if err != nil {
		return RunRecord{}, err
	}
	defer tx.Rollback()

	row, err := withLogs(tx.Run.Query().Where(run.IDEQ(id))).First(ctx)
	if err != nil {
		return RunRecord{}, notFoundErr(err)
	}
	if err := tx.Commit(); err != nil {
		return RunRecord{}, err
	}
	return runToRecord(row), nil
}

func (p *postgres) ListActiveRuns() ([]RunRecord, error) {
	return p.listRuns(run.StateNotIn(terminalStates()...))
}

func (p *postgres) ListAll() ([]RunRecord, error) {
	return p.listRuns()
}

const runPageSize = 1000

func (p *postgres) listRuns(where ...predicate.Run) ([]RunRecord, error) {
	ctx := context.Background()
	tx, err := p.snapshot(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	out := make([]RunRecord, 0)
	query := withLogs(tx.Run.Query().Where(where...))
	for cursor := ""; ; {
		rows, err := pageRuns(ctx, query, cursor)
		if err != nil {
			return nil, err
		}
		for _, row := range rows {
			out = append(out, runToRecord(row))
		}
		if len(rows) < runPageSize {
			break
		}
		cursor = rows[len(rows)-1].ID
	}
	return out, tx.Commit()
}

func (p *postgres) ListRunStatuses() ([]wes.RunStatus, error) {
	ctx := context.Background()
	tx, err := p.snapshot(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	out := make([]wes.RunStatus, 0)
	query := tx.Run.Query()
	query.Select(run.FieldID, run.FieldState)
	for cursor := ""; ; {
		rows, err := pageRuns(ctx, query, cursor)
		if err != nil {
			return nil, err
		}
		for _, row := range rows {
			state := wes.State(row.State)
			out = append(out, wes.RunStatus{RunId: row.ID, State: &state})
		}
		if len(rows) < runPageSize {
			break
		}
		cursor = rows[len(rows)-1].ID
	}
	return out, tx.Commit()
}

func pageRuns(ctx context.Context, query *ent.RunQuery, after string) ([]*ent.Run, error) {
	page := query.Clone().Order(ent.Asc(run.FieldID)).Limit(runPageSize)
	if after != "" {
		page.Where(run.IDGT(after))
	}
	return page.All(ctx)
}

func withLogs(q *ent.RunQuery) *ent.RunQuery {
	return q.WithRunLog().
		WithTaskLogs(func(tasks *ent.TaskLogQuery) { tasks.Order(ent.Asc(tasklog.FieldPosition)) })
}

// runToRecord converts one ent row (plus its loaded edges) into a RunRecord.
func runToRecord(r *ent.Run) RunRecord {
	rec := RunRecord{
		ID:                r.ID,
		State:             wes.State(r.State),
		BackendID:         r.BackendID,
		OutputDir:         r.OutputDir,
		EngineName:        r.EngineName,
		DispatchToken:     r.DispatchToken,
		DispatchStartedAt: r.DispatchStartedAt,
		Request: wes.RunRequest{
			WorkflowUrl:              r.WorkflowURL,
			WorkflowType:             r.WorkflowType,
			WorkflowTypeVersion:      r.WorkflowTypeVersion,
			WorkflowEngine:           r.WorkflowEngine,
			WorkflowEngineVersion:    r.WorkflowEngineVersion,
			WorkflowParams:           r.WorkflowParams,
			Tags:                     r.Tags,
			WorkflowEngineParameters: r.WorkflowEngineParams,
		},
	}
	if r.Edges.RunLog != nil {
		rec.RunLog = toWESLog(r.Edges.RunLog)
	}
	// len, not != nil: ent hands back an empty non-nil slice when the edge was
	// loaded but matched nothing, and the memory impl reports "no tasks" as nil.
	if len(r.Edges.TaskLogs) > 0 {
		rec.TaskLogs = make([]wes.TaskLog, 0, len(r.Edges.TaskLogs))
		for _, tl := range r.Edges.TaskLogs {
			rec.TaskLogs = append(rec.TaskLogs, toWESTaskLog(tl))
		}
	}
	return rec
}

// toWESLog maps a run_logs row onto the WES Log type.
func toWESLog(l *ent.RunLog) wes.Log {
	return wes.Log{
		Name:       l.Name,
		Cmd:        l.Cmd,
		StartTime:  l.StartTime,
		EndTime:    l.EndTime,
		Stdout:     l.Stdout,
		Stderr:     l.Stderr,
		ExitCode:   l.ExitCode,
		SystemLogs: l.SystemLogs,
	}
}

// toWESTaskLog maps a task_logs row onto the WES TaskLog type.
func toWESTaskLog(t *ent.TaskLog) wes.TaskLog {
	return wes.TaskLog{
		Id:         t.TaskID,
		Name:       t.Name,
		Cmd:        t.Cmd,
		StartTime:  t.StartTime,
		EndTime:    t.EndTime,
		Stdout:     t.Stdout,
		Stderr:     t.Stderr,
		ExitCode:   t.ExitCode,
		SystemLogs: t.SystemLogs,
		TesUri:     t.TesURI,
	}
}
