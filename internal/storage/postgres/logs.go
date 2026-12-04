package postgres

import (
	"context"
	"fmt"

	"github.com/calypr/turbine/apigen/server/wes"
	"github.com/calypr/turbine/dbi"
	"github.com/calypr/turbine/internal/storage/postgres/internal/generated/ent"
	"github.com/calypr/turbine/internal/storage/postgres/internal/generated/ent/run"
	"github.com/calypr/turbine/internal/storage/postgres/internal/generated/ent/runlog"
	"github.com/calypr/turbine/internal/storage/postgres/internal/generated/ent/tasklog"
)

// SetLog records the run's top-level log and per-task logs for id.
//
// The run_logs row is upserted and the run's task_logs rows are rewritten as a
// unit inside one transaction, so a reader never observes a half-applied log.
func (p *Store) SetLog(id string, log wes.Log, tasks []wes.TaskLog) error {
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
		return rollback(tx, dbi.ErrNotFound)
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
