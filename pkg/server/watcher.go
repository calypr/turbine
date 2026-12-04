package server

import (
	"context"
	"crypto/rand"
	"log/slog"
	"sync"
	"time"

	"github.com/calypr/turbine/pkg/runner"
	generated_wes "github.com/calypr/turbine/pkg/server/generated/wes"
	"github.com/calypr/turbine/pkg/storage"
)

// Watcher is the single background goroutine that drives run lifecycles. On
// each tick it scans the database for runs that are not yet terminal and, for
// each:
//
//   - completes a CANCELING run by moving it to CANCELED (no backend
//     cancellation is issued);
//   - submits a not-yet-submitted run (no backend id) to its runner and
//     records the backend id; and
//   - polls a submitted run's runner for its current state and records it.
//
// Polling uses per-run exponential backoff: a run's first poll happens as soon
// as it is submitted, and each subsequent non-terminal poll doubles the wait up
// to PollOptions.Max. A CANCELING or failing run is finalized immediately and
// never polled again.
const dispatchRecoveryWindow = 2 * time.Minute

type Watcher struct {
	srv    *WESServer
	poll   PollOptions
	ctx    context.Context
	cancel context.CancelFunc

	mu       sync.Mutex
	last     map[string]time.Time     // when each run was last polled/submitted
	interval map[string]time.Duration // current backoff interval per run
}

// NewWatcher builds a Watcher over srv, taking the poll schedule from the
// server's current configuration.
func NewWatcher(srv *WESServer) *Watcher {
	srv.mu.RLock()
	poll := srv.poll
	srv.mu.RUnlock()

	ctx, cancel := context.WithCancel(context.Background())
	return &Watcher{
		srv:      srv,
		poll:     poll,
		ctx:      ctx,
		cancel:   cancel,
		last:     make(map[string]time.Time),
		interval: make(map[string]time.Duration),
	}
}

// Start launches the watcher's background loop.
func (w *Watcher) Start() {
	slog.Info("starting watcher")
	go w.loop()
}

// Stop cancels the background loop.
func (w *Watcher) Stop() {
	w.cancel()
}

// loop wakes once per initial poll interval, then processes active runs. The
// initial interval is short so newly submitted runs are picked up quickly;
// per-run backoff (in the interval map) spaces out subsequent polls.
func (w *Watcher) loop() {
	tick := w.poll.Initial
	if tick <= 0 {
		tick = time.Second
	}
	ticker := time.NewTicker(tick)
	defer ticker.Stop()
	for {
		select {
		case <-w.ctx.Done():
			return
		case <-ticker.C:
			w.tick()
		}
	}
}

// tick processes one pass over all active runs.
func (w *Watcher) tick() {
	runs, err := w.srv.db.ListActiveRuns()
	if err != nil {
		return
	}
	for _, rec := range runs {
		w.process(rec)
	}
}

// process advances a single run's lifecycle.
func (w *Watcher) process(rec storage.RunRecord) {
	// A CANCELING run is finalized to CANCELED immediately. No backend
	// cancellation is issued; the backend task, if any, simply goes unobserved.
	if rec.State == generated_wes.CANCELING {
		w.finalize(rec.ID, generated_wes.CANCELED)
		return
	}

	runner := w.engineFor(rec.EngineName)
	if runner == nil {
		// No usable engine for this run: it cannot be executed.
		w.finalize(rec.ID, generated_wes.SYSTEMERROR)
		return
	}

	// Not yet submitted: dispatch to the runner's backend and record the
	// backend id so subsequent ticks poll it.
	if rec.BackendID == "" {
		if rec.DispatchToken == "" {
			w.submit(rec, runner)
		} else if w.due(rec.ID) {
			w.reconcileDispatch(rec, runner)
		}
		return
	}

	// Submitted: poll only when the run's backoff window has elapsed.
	if !w.due(rec.ID) {
		return
	}
	w.pollStatus(rec, runner)
}

// submit dispatches a run to its runner and records the backend id on success.
// On an ambiguous failure, a later tick looks up the claim in the backend.
func (w *Watcher) submit(rec storage.RunRecord, r runnerIface) {
	token := rand.Text()
	claimed, err := w.srv.db.ClaimDispatch(rec.ID, token, time.Now())
	if err != nil {
		slog.Warn("run dispatch claim failed", "run_id", rec.ID, "error", err)
		return
	}
	if !claimed {
		return
	}

	slog.Info("submit", "run_id", rec.ID)
	// rec.Request is a deep copy (from ListActiveRuns), so it is safe to set the
	// run-id tag on it. The WES request itself does not carry its own id (the id
	// is minted by db.AddRun after the request is received), so runners that need
	// it (e.g. to derive an s3:// output destination) read it from this tag.
	tags := make(map[string]string, 1)
	if rec.Request.Tags != nil {
		for k, v := range *rec.Request.Tags {
			tags[k] = v
		}
	}
	tags[runner.RunIDTag] = rec.ID
	tags[runner.DispatchTokenTag] = token
	rec.Request.Tags = &tags

	backendID, err := r.RunTask(rec.Request)
	if err != nil {
		slog.Error("run dispatch failed", "run_id", rec.ID, "error", err)
		if _, canRecover := r.(runner.DispatchLookup); canRecover {
			w.arm(rec.ID, true)
		} else {
			w.finalize(rec.ID, generated_wes.SYSTEMERROR)
		}
		return
	}
	w.recordBackendID(rec.ID, backendID)
}

func (w *Watcher) reconcileDispatch(rec storage.RunRecord, r runnerIface) {
	lookup, canRecover := r.(runner.DispatchLookup)
	if canRecover {
		backendID, err := lookup.LookupDispatch(rec.DispatchToken)
		if err != nil {
			slog.Warn("run dispatch lookup failed", "run_id", rec.ID, "error", err)
			w.arm(rec.ID, true)
			return
		}
		if backendID != "" {
			w.recordBackendID(rec.ID, backendID)
			return
		}
	}
	if rec.DispatchStartedAt != nil && time.Since(*rec.DispatchStartedAt) >= dispatchRecoveryWindow {
		failed, err := w.srv.db.FailDispatch(rec.ID, rec.DispatchToken)
		if err != nil {
			slog.Warn("run dispatch failure could not be stored", "run_id", rec.ID, "error", err)
			w.arm(rec.ID, true)
			return
		}
		if failed {
			slog.Error("run dispatch could not be recovered", "run_id", rec.ID)
		}
		w.clear(rec.ID)
		return
	}
	w.arm(rec.ID, true)
}

func (w *Watcher) recordBackendID(runID, backendID string) {
	if err := w.srv.db.SetBackendID(runID, backendID); err != nil {
		slog.Warn("backend task ID store failed", "run_id", runID, "backend_id", backendID, "error", err)
		w.arm(runID, true)
		return
	}
	// Arm with a zero interval so the first status poll happens on the very
	// next tick (prompt feedback for a freshly submitted run).
	w.arm(runID, false)
}

// pollStatus queries the runner for the run's current state and records it,
// then arms the next backoff interval (unless the state is terminal). When the
// state is terminal, it also captures the run's logs (best-effort) and stores
// them so GetRunLog / ListTasks / GetTask can serve them.
func (w *Watcher) pollStatus(rec storage.RunRecord, runner runnerIface) {
	state, err := runner.Status(rec.BackendID)
	if err != nil {
		// Transient backend error: keep the current state and retry later.
		slog.Warn("run status poll failed", "run_id", rec.ID, "backend_id", rec.BackendID, "error", err)
		w.arm(rec.ID, true)
		return
	}

	if err := w.srv.db.UpdateRunState(rec.ID, state); err != nil {
		return
	}
	if storage.IsTerminalState(state) {
		w.captureLogs(rec, runner)
		w.clear(rec.ID)
	} else {
		w.arm(rec.ID, true)
	}
}

// captureLogs fetches the run's top-level log and per-task logs from the
// runner and stores them on the run record. It is best-effort: a failure to
// read logs (e.g. the backend no longer has the task) does not change the
// run's terminal state — it is logged and the run is left log-less.
func (w *Watcher) captureLogs(rec storage.RunRecord, runner runnerIface) {
	log, tasks, err := runner.Logs(rec.BackendID, rec.ID)
	if err != nil {
		slog.Warn("run log capture failed", "run_id", rec.ID, "backend_id", rec.BackendID, "error", err)
		return
	}
	if err := w.srv.db.SetLog(rec.ID, log, tasks); err != nil {
		slog.Warn("run log store failed", "run_id", rec.ID, "error", err)
	}
}

// finalize records a terminal state and drops the run's backoff bookkeeping.
// When the run has a backend id, it first tries to capture logs (best-effort).
func (w *Watcher) finalize(runID string, state generated_wes.State) {
	if rec, err := w.srv.db.GetRun(runID); err == nil && rec.BackendID != "" {
		runner := w.engineFor(rec.EngineName)
		if runner != nil {
			w.captureLogs(rec, runner)
		}
	}
	if err := w.srv.db.UpdateRunState(runID, state); err != nil {
		slog.Warn("run state store failed", "run_id", runID, "state", state, "error", err)
	}
	w.clear(runID)
}

// runnerIface is the subset of runner.Runner the watcher depends on. Using an
// interface keeps the watcher decoupled and trivially testable.
type runnerIface interface {
	RunTask(task generated_wes.RunRequest) (string, error)
	Status(backendID string) (generated_wes.State, error)
	Logs(backendID string, runID string) (generated_wes.Log, []generated_wes.TaskLog, error)
}

// engineFor returns the runner for name, or the sole configured engine when
// name is empty, or nil when none can be resolved.
func (w *Watcher) engineFor(name string) runnerIface {
	w.srv.mu.RLock()
	defer w.srv.mu.RUnlock()

	if name != "" {
		return w.srv.engines[name]
	}
	if len(w.srv.engines) == 1 {
		for _, r := range w.srv.engines {
			return r
		}
	}
	return nil
}

// --- per-run exponential backoff ---

// due reports whether a run's next poll is due, i.e. at least its current
// backoff interval has elapsed since it was last armed.
func (w *Watcher) due(runID string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	last, ok := w.last[runID]
	if !ok {
		return true
	}
	interval := w.interval[runID]
	if interval <= 0 {
		return true
	}
	return time.Since(last) >= interval
}

// arm sets a run's next poll. When increasing is false the interval is reset to
// zero so the next poll is immediate; when true it doubles (or is set to
// Initial if unset) and is capped at Max.
func (w *Watcher) arm(runID string, increasing bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.last[runID] = time.Now()
	if !increasing {
		w.interval[runID] = 0
		return
	}
	next := w.interval[runID] * 2
	if next == 0 {
		next = w.poll.Initial
	}
	if w.poll.Max > 0 && next > w.poll.Max {
		next = w.poll.Max
	}
	w.interval[runID] = next
}

// clear drops a run's backoff bookkeeping (used once a run is terminal).
func (w *Watcher) clear(runID string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	delete(w.last, runID)
	delete(w.interval, runID)
}
