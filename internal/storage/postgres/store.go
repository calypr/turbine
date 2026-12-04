package postgres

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
	"github.com/calypr/turbine/dbi"
	"github.com/calypr/turbine/internal/storage/postgres/internal/generated/ent"
	"github.com/calypr/turbine/internal/storage/postgres/internal/generated/ent/run"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/lock"
)

// migrationsFS holds the versioned SQL migrations applied by Connect. Goose owns
// DDL here: ent's own auto-migration is deliberately not used, so migrations/
// is the only place schema changes land.
//
//go:embed migrations/*.sql
var migrationsFS embed.FS

// Store is the Postgres implementation of Database, built on the generated ent
// client (internal/ent) over the pgx driver.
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
type Store struct {
	dsn       string
	sqlDB     *sql.DB
	client    *ent.Client
	connected bool
}

// New returns a new Postgres Database bound to dsn (a standard Postgres
// connection string, e.g. "postgres://user:pass@host:5432/turbine?sslmode=disable").
// Call Connect before use.
func New(dsn string) *Store {
	return &Store{dsn: dsn}
}

// Connect opens the connection pool, applies pending SQL migrations, and builds
// the ent client.
//
// Migrations run here rather than in a separate step so Turbine can be pointed at
// an empty database and just work, which is what the test harness and CI rely on.
// Goose takes a session lock while migrating, so instances starting concurrently
// are safe.
func (p *Store) Connect() error {
	ctx := context.Background()

	connCfg, err := pgx.ParseConfig(p.dsn)
	if err != nil {
		return fmt.Errorf("dbi: parse dsn: %w", err)
	}
	sqlDB := stdlib.OpenDB(*connCfg)
	if err := sqlDB.PingContext(ctx); err != nil {
		_ = sqlDB.Close()
		return fmt.Errorf("dbi: ping: %w", err)
	}
	if err := runMigrations(ctx, sqlDB); err != nil {
		_ = sqlDB.Close()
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
func (p *Store) Close() error {
	p.client = nil
	if p.sqlDB == nil {
		return nil
	}
	err := p.sqlDB.Close()
	p.sqlDB = nil
	p.connected = false
	return err
}

func (p *Store) checkConnected() error {
	if !p.connected || p.client == nil {
		return dbi.ErrNotConnected
	}
	return nil
}

// notFoundErr maps ent's and database/sql's "no such row" sentinels onto
// dbi.ErrNotFound and passes everything else through unchanged.
func notFoundErr(err error) error {
	switch {
	case err == nil:
		return nil
	case ent.IsNotFound(err), errors.Is(err, sql.ErrNoRows):
		return dbi.ErrNotFound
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
func (p *Store) AddRun(req wes.RunRequest, engineName string) (string, error) {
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
func (p *Store) nextID(ctx context.Context) (string, error) {
	var n int64
	if err := p.sqlDB.QueryRowContext(ctx, `SELECT nextval('run_id_seq')`).Scan(&n); err != nil {
		return "", fmt.Errorf("dbi: allocate id: %w", err)
	}
	return fmt.Sprintf("run-%d", n), nil
}

// UpdateRunState sets the WES state for id. It returns an error if no run exists
// for id.
func (p *Store) UpdateRunState(id string, state wes.State) error {
	if err := p.checkConnected(); err != nil {
		return err
	}
	err := p.client.Run.UpdateOneID(id).SetState(string(state)).Exec(context.Background())
	return notFoundErr(err)
}

func (p *Store) ClaimDispatch(id, token string, startedAt time.Time) (bool, error) {
	if err := p.checkConnected(); err != nil {
		return false, err
	}
	n, err := p.client.Run.Update().Where(
		run.IDEQ(id), run.StateEQ(string(wes.INITIALIZING)), run.BackendIDEQ(""), run.DispatchTokenEQ(""),
	).SetDispatchToken(token).SetDispatchStartedAt(startedAt).Save(context.Background())
	return n == 1, err
}

func (p *Store) FailDispatch(id, token string) (bool, error) {
	if err := p.checkConnected(); err != nil {
		return false, err
	}
	n, err := p.client.Run.Update().Where(
		run.IDEQ(id), run.StateEQ(string(wes.INITIALIZING)), run.BackendIDEQ(""), run.DispatchTokenEQ(token),
	).SetState(string(wes.SYSTEMERROR)).Save(context.Background())
	return n == 1, err
}

// SetBackendID records the runner's backend identifier for id.
func (p *Store) SetBackendID(id string, backendID string) error {
	if err := p.checkConnected(); err != nil {
		return err
	}
	err := p.client.Run.UpdateOneID(id).SetBackendID(backendID).Exec(context.Background())
	return notFoundErr(err)
}

// SetOutputDir records the s3:// output destination for id.
func (p *Store) SetOutputDir(id string, dir string) error {
	if err := p.checkConnected(); err != nil {
		return err
	}
	err := p.client.Run.UpdateOneID(id).SetOutputDir(dir).Exec(context.Background())
	return notFoundErr(err)
}
