package postgres

import (
	"context"
	"database/sql"

	"github.com/calypr/turbine/pkg/server/generated/wes"
	"github.com/calypr/turbine/pkg/storage"
	"github.com/calypr/turbine/pkg/storage/postgres/generated/ent"
	"github.com/calypr/turbine/pkg/storage/postgres/generated/ent/predicate"
	"github.com/calypr/turbine/pkg/storage/postgres/generated/ent/run"
	"github.com/calypr/turbine/pkg/storage/postgres/generated/ent/tasklog"
)

// snapshot keeps the run row and its log edges on the same database snapshot.
func (p *Store) snapshot(ctx context.Context) (*ent.Tx, error) {
	if err := p.checkConnected(); err != nil {
		return nil, err
	}
	return p.client.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
}

func (p *Store) GetRun(id string) (storage.RunRecord, error) {
	ctx := context.Background()
	tx, err := p.snapshot(ctx)
	if err != nil {
		return storage.RunRecord{}, err
	}
	defer func() { _ = tx.Rollback() }()

	row, err := withLogs(tx.Run.Query().Where(run.IDEQ(id))).First(ctx)
	if err != nil {
		return storage.RunRecord{}, notFoundErr(err)
	}
	if err := tx.Commit(); err != nil {
		return storage.RunRecord{}, err
	}
	return runToRecord(row), nil
}

func (p *Store) ListActiveRuns() ([]storage.RunRecord, error) {
	return p.listRuns(run.StateNotIn(terminalStates()...))
}

func (p *Store) ListAll() ([]storage.RunRecord, error) {
	return p.listRuns()
}

const runPageSize = 1000

func (p *Store) listRuns(where ...predicate.Run) ([]storage.RunRecord, error) {
	ctx := context.Background()
	tx, err := p.snapshot(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	out := make([]storage.RunRecord, 0)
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

func (p *Store) ListRunStatuses() ([]wes.RunStatus, error) {
	ctx := context.Background()
	tx, err := p.snapshot(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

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

// runToRecord converts one ent row (plus its loaded edges) into a storage.RunRecord.
func runToRecord(r *ent.Run) storage.RunRecord {
	rec := storage.RunRecord{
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
