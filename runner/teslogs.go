package runner

import (
	"context"
	"log/slog"
	"time"

	generated_wes "github.com/calypr/turbine/apigen/server/wes"
	"github.com/calypr/turbine/internal/tesclient"
)

// tesLogsHelper is a shared helper for TES-backed runners (Nextflow, Sprocket)
// that captures the top-level manager task log and, when available, the nested
// task logs (one per engine step) from the TES backend.
//
// The TES spec provides logs at the task level via task.logs[]:
//   - tesTaskLog.start_time / end_time: task-level timing
//   - tesTaskLog.logs[]: one per executor, with stdout/stderr/exit_code
//   - tesTaskLog.system_logs: implementation-defined lines
//
// For nested task enumeration, we call ListTasks with a tag filter
// (tag_key = turbine.run_id, tag_value = the run id) and match tasks whose
// ID is not the manager task. This relies on the engine (nf-ga4gh, Sprocket)
// propagating the manager's tags to nested tasks — when they do not, the
// list is empty and only the manager's log is returned.
type tesLogsHelper struct {
	tes *tesclient.Client
}

func lookupTESDispatch(tes *tesclient.Client, token string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	filter := tesclient.ListTasksFilter{Tags: map[string]string{DispatchTokenTag: token}}
	for {
		page, err := tes.ListTasks(ctx, filter)
		if err != nil {
			return "", err
		}
		for _, task := range page.Tasks {
			if task != nil && task.Tags[DispatchTokenTag] == token {
				return task.ID, nil
			}
		}
		if page.NextPageToken == "" {
			return "", nil
		}
		filter.PageToken = page.NextPageToken
	}
}

// tesTaskLogToWesLog converts the TES manager task's log (from GetTask FULL
// view) into the WES Log type. It picks the last log entry (the final attempt)
// and the first executor log for stdout/stderr/exit_code. message is the
// task-level status message the server may provide (e.g. Funnel's reason for
// an error state); when present it is carried in the log's system_logs so the
// WES GetRunLog response surfaces it.
func tesTaskLogToWesLog(name, message string, logs []*tesclient.TaskLog) generated_wes.Log {
	log := generated_wes.Log{Name: &name}
	if len(logs) == 0 {
		if message != "" {
			msgs := []string{message}
			log.SystemLogs = &msgs
		}
		return log
	}

	// Use the last log entry (final attempt).
	tlog := logs[len(logs)-1]
	if tlog.StartTime != "" {
		log.StartTime = &tlog.StartTime
	}
	if tlog.EndTime != "" {
		log.EndTime = &tlog.EndTime
	}
	// The task's status message (when the server provides one) is part of the
	// diagnostic information for the run, so surface it alongside any
	// executor-provided system logs.
	sysLogs := make([]string, 0, len(tlog.SystemLogs)+1)
	if message != "" {
		sysLogs = append(sysLogs, message)
	}
	sysLogs = append(sysLogs, tlog.SystemLogs...)
	if len(sysLogs) > 0 {
		log.SystemLogs = &sysLogs
	}

	// Pick the first executor log for stdout/stderr/exit_code. The el pointers
	// (el.Stdout / el.Stderr) point into a copy of the tesclient.TaskLog that
	// was decoded from JSON — but the underlying strings are immutable Go
	// strings, so aliasing them is safe and avoids a second allocation.
	if len(tlog.Logs) > 0 {
		el := tlog.Logs[0]
		if el.Stdout != "" {
			log.Stdout = &el.Stdout
		}
		if el.Stderr != "" {
			log.Stderr = &el.Stderr
		}
		code := el.ExitCode
		log.ExitCode = &code
	}
	return log
}

// tesTaskToWesTaskLog converts a TES task (from ListTasks) into a WES TaskLog.
func tesTaskToWesTaskLog(task *tesclient.TaskStatus) generated_wes.TaskLog {
	name := task.Name
	if name == "" {
		name = task.ID
	}
	tl := generated_wes.TaskLog{
		Id:   task.ID,
		Name: name,
	}
	if len(task.Logs) > 0 {
		tlog := task.Logs[len(task.Logs)-1]
		if tlog.StartTime != "" {
			tl.StartTime = &tlog.StartTime
		}
		if tlog.EndTime != "" {
			tl.EndTime = &tlog.EndTime
		}
		if len(tlog.Logs) > 0 {
			el := tlog.Logs[0]
			if el.Stdout != "" {
				tl.Stdout = &el.Stdout
			}
			if el.Stderr != "" {
				tl.Stderr = &el.Stderr
			}
			code := el.ExitCode
			tl.ExitCode = &code
		}
	}
	return tl
}

// fetchManagerLog returns the manager task's top-level WES Log.
func (h *tesLogsHelper) fetchManagerLog(backendID string) (generated_wes.Log, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	status, err := h.tes.GetTask(ctx, backendID)
	if err != nil {
		return generated_wes.Log{}, err
	}
	name := status.Name
	if name == "" {
		name = "workflow"
	}
	return tesTaskLogToWesLog(name, status.Message, status.Logs), nil
}

// fetchNestedTaskLogs returns one WES TaskLog per nested task (the engine's
// steps), excluding the manager task itself. It queries ListTasks with a tag
// filter (turbine.run_id) and collects all tasks whose ID != managerID.
func (h *tesLogsHelper) fetchNestedTaskLogs(managerID string, runID string) []generated_wes.TaskLog {
	if runID == "" {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	page, err := h.tes.ListTasks(ctx, tesclient.ListTasksFilter{
		Tags: map[string]string{RunIDTag: runID},
	})
	if err != nil {
		// The manager's log is still useful; a nested-task enumeration failure
		// must not discard it (or the caller's already-captured state), so
		// log it here instead of propagating.
		slog.Warn("failed to list nested TES tasks", "run_id", runID, "manager_id", managerID, "error", err)
		return nil
	}

	var out []generated_wes.TaskLog
	for _, task := range page.Tasks {
		if task.ID == managerID {
			continue
		}
		out = append(out, tesTaskToWesTaskLog(task))
	}
	return out
}

// Logs implements the Runner.Logs method for a TES-backed runner.
// managerID is the backend task id, and runID is the WES run id (read from the
// task tags). The two parameters let the helper distinguish the manager task
// from nested tasks when calling ListTasks.
//
// fetchManagerLog's error is always fatal to the whole call (without it there
// is no top-level log at all). fetchNestedTaskLogs, by contrast, swallows its
// own errors (see its ListTasks branch) and returns a possibly-empty slice:
// the manager log is already in hand and must not be lost because nested-task
// enumeration failed.
func (h *tesLogsHelper) Logs(managerID string, runID string) (generated_wes.Log, []generated_wes.TaskLog, error) {
	log, err := h.fetchManagerLog(managerID)
	if err != nil {
		return generated_wes.Log{}, nil, err
	}
	tasks := h.fetchNestedTaskLogs(managerID, runID)
	return log, tasks, nil
}
