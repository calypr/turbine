package tesclient

// Package tesclient is a minimal, hand-rolled client for the GA4GH Task
// Execution Service (TES) v1 API. It talks to a Funnel server (or any TES
// implementation) over HTTP and is intentionally small: it can submit a single
// top-level task and read that task's status. Polling/backoff lives in the
// caller (the WES server's dispatch loop), not here.
//
// The GA4GH TES OpenAPI spec is not vendored in this repo yet, so the request
// and response types below are a minimal subset of the v1 schema, shaped to the
// fields Turbine emits for a single top-level task. Field names use the
// GA4GH "camelCase" JSON tags (e.g. "ignoreError", "mountPath").

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
)

// APIPath is the GA4GH TES API v1 prefix the client is mounted at. Funnel serves
// its TES endpoints under "/ga4gh/tes/v1".
const APIPath = "ga4gh/tes/v1"

// Terminal task statuses. A poll loop treats any of these as "done".
const (
	StatusQueued       = "QUEUED"
	StatusInitializing = "INITIALIZING"
	StatusRunning      = "RUNNING"
	StatusPaused       = "PAUSED"
	StatusComplete     = "COMPLETE"
	StatusExecutorErr  = "EXECUTOR_ERROR"
	StatusSystemErr    = "SYSTEM_ERROR"
	StatusCanceled     = "CANCELED"
	StatusCanceling    = "CANCELING"
	StatusPreempted    = "PREEMPTED"
	StatusUnknown      = "UNKNOWN"
)

// IsTerminal reports whether a TES task status is a terminal state.
func IsTerminal(status string) bool {
	switch status {
	case StatusComplete, StatusExecutorErr, StatusSystemErr,
		StatusCanceled, StatusCanceling, StatusPreempted:
		return true
	default:
		return false
	}
}

// Executor is a single step of a TES task. For Turbine's top-level dispatch the
// task has exactly one executor whose image is the workflow runner.
type Executor struct {
	// Image is the container image that runs this executor.
	Image string `json:"image"`
	// Command is required by the TES schema and must be non-empty for Funnel
	// validation. Passing the image ENTRYPOINT preserves container semantics
	// while satisfying the required field.
	Command []string `json:"command"`
	// Workdir is the working directory inside the container.
	Workdir string `json:"workdir,omitempty"`
	// Env carries the executor's environment (the runner's env contract).
	Env map[string]string `json:"env,omitempty"`
	// IgnoreError, when true, makes a non-zero exit a success.
	IgnoreError *bool `json:"ignoreError,omitempty"`
	// ID is optional and lets a client reference this executor.
	ID string `json:"id,omitempty"`
}

// Resources describes the compute resources an executor requests. All fields are
// optional (GA4GH permits nulls).
type Resources struct {
	CpuCores *float64 `json:"cpu_cores,omitempty"`
	RamGb    *float64 `json:"ram_gb,omitempty"`
	DiskGb   *float64 `json:"disk_gb,omitempty"`
}

// Input declares a task input file the TES server materializes into the
// container before any executor runs. Per the GA4GH TES v1.2 spec (tesInput),
// path is required and url carries the object-store location (e.g. an s3://
// URL) that the server resolves and places at path.
type Input struct {
	// URL is the object-store location of the input (e.g. "s3://bucket/key").
	URL string `json:"url"`
	// Path is the absolute path inside the container the input is placed at.
	Path string `json:"path"`
	// Name is an optional user-facing name for the input.
	Name string `json:"name,omitempty"`
	// Type is FILE or DIRECTORY (the spec's tesFileType); optional.
	Type string `json:"type,omitempty"`
}

// Output declares a task output file the TES server copies out of the
// container (from path) into object-store storage (at url) after the task
// completes. Per the GA4GH TES v1.2 spec (tesOutput), path is required.
type Output struct {
	// URL is the object-store location the output is copied to (e.g. an
	// "s3://bucket/prefix/" directory).
	URL string `json:"url,omitempty"`
	// Path is the absolute path inside the container to copy out.
	Path string `json:"path"`
	// Name is an optional user-facing name for the output.
	Name string `json:"name,omitempty"`
	// Type is FILE or DIRECTORY (the spec's tesFileType); optional.
	Type string `json:"type,omitempty"`
}

// Task is the top-level GA4GH TES task created via POST /tasks. Inputs and
// Outputs are task-level per the TES v1.2 schema (they are not per-executor).
// Volumes are a string array of container mount paths; the TES server
// initializes them as (rw) temporary directories at those paths.
type Task struct {
	ID        string            `json:"id,omitempty"`
	Executors []Executor        `json:"executors"`
	Resources *Resources        `json:"resources,omitempty"`
	Volumes   []string          `json:"volumes,omitempty"`
	Inputs    []Input           `json:"inputs,omitempty"`
	Outputs   []Output          `json:"outputs,omitempty"`
	Tags      map[string]string `json:"tags,omitempty"`
}

// TaskStatus is the subset of a GET /tasks/{id} response Turbine tracks.
type TaskStatus struct {
	// ID is the task id echoed back by the server.
	ID string `json:"id"`
	// Name is the user-provided task name (the engine may set it to the step
	// name for nested tasks).
	Name string `json:"name,omitempty"`
	// Status is one of the Status* constants above. The GA4GH TES wire field
	// for this is "state" (e.g. Funnel's GET /tasks/{id} response), not
	// "status" — don't rename the JSON tag back without re-checking a live
	// Funnel response.
	Status string `json:"state"`
	// Message is a human-readable status message, when the server provides one.
	Message string `json:"message,omitempty"`
	// Logs carries the task's logging entries (one per attempt; the last is
	// the one that matters for a completed run). Populated only by GetTaskFull,
	// since a MINIMAL/BASIC view omits it.
	Logs []*TaskLog `json:"logs,omitempty"`
	// Tags are the key-value tags the task was created with. The manager task
	// carries the Turbine run id under RunIDTag ("turbine.run_id"); nested
	// tasks may or may not inherit it depending on the engine.
	Tags map[string]string `json:"tags,omitempty"`
}

// ExecutorLog is the TES executor log (one per executor in a task attempt).
// Mirrors the TES spec's tesExecutorLog. Per the spec, stdout/stderr are
// "meant for convenience" — an implementation may return the raw content, a
// head/tail, or a URL reference; Turbine passes whatever it gets through.
type ExecutorLog struct {
	// StartTime is when the executor started (RFC 3339).
	StartTime string `json:"start_time,omitempty"`
	// EndTime is when the executor ended (RFC 3339).
	EndTime string `json:"end_time,omitempty"`
	// Stdout is the executor's stdout (content or a URL reference).
	Stdout string `json:"stdout,omitempty"`
	// Stderr is the executor's stderr (content or a URL reference).
	Stderr string `json:"stderr,omitempty"`
	// ExitCode is the executor's exit code (0 on success).
	ExitCode int32 `json:"exit_code"`
}

// TaskLog is one logging entry for a task attempt. Mirrors the TES spec's
// tesTaskLog. A task that succeeded on the first attempt has exactly one
// entry; a retried task appends one per attempt.
type TaskLog struct {
	// StartTime is when the task started (RFC 3339).
	StartTime string `json:"start_time,omitempty"`
	// EndTime is when the task ended (RFC 3339).
	EndTime string `json:"end_time,omitempty"`
	// Logs holds one ExecutorLog per executor that ran in this attempt.
	Logs []*ExecutorLog `json:"logs,omitempty"`
	// SystemLogs are implementation-defined system log lines.
	SystemLogs []string `json:"system_logs,omitempty"`
	// Metadata is arbitrary logging metadata from the implementation.
	Metadata map[string]string `json:"metadata,omitempty"`
}

// ListTasksFilter narrows a ListTasks query. Only the fields Turbine needs are
// modeled: tag equality filtering (used to find a run's nested tasks) plus
// pagination. A nil/empty filter lists every task the server holds.
type ListTasksFilter struct {
	// NamePrefix matches tasks whose name starts with this string.
	NamePrefix string
	// Tags, when non-empty, restricts the result to tasks carrying every
	// listed key/value pair.
	Tags map[string]string
	// PageSize is the number of tasks per page (0 => server default).
	PageSize int32
	// PageToken continues a prior page ("" for the first).
	PageToken string
}

// ListTasksResponse is a page of a ListTasks result.
type ListTasksResponse struct {
	// Tasks are the tasks on this page (each with its full log set when the
	// server honored the FULL view — Turbine always requests it).
	Tasks []*TaskStatus
	// NextPageToken continues to the next page ("", or absent, when done).
	NextPageToken string `json:"next_page_token,omitempty"`
}

// Client is a minimal GA4GH TES client rooted at a Funnel/TES base URL.
type Client struct {
	// BaseURL is the TES API base, e.g. "http://host.docker.internal:8000".
	// The APIPath prefix is appended to each request.
	BaseURL string
	// HTTPClient is the underlying transport; defaults to http.DefaultClient.
	HTTPClient *http.Client
}

// NewClient builds a TES client from a base URL (e.g.
// "http://127.0.0.1:8000"), appending the TES API path. A trailing slash on
// the base URL is tolerated and collapsed.
func NewClient(baseURL string) *Client {
	return &Client{
		BaseURL:    trimTrailingSlash(baseURL),
		HTTPClient: http.DefaultClient,
	}
}

// CreateTask submits a new task and returns the server-assigned task id.
// It issues POST {base}/tasks and decodes the "id" from the response body. A
// non-2xx status is returned as an error carrying the response body.
func (c *Client) CreateTask(ctx context.Context, task Task) (string, error) {
	normalizeTask(&task)
	body, err := json.Marshal(task)
	if err != nil {
		return "", fmt.Errorf("marshal task: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url("tasks"), bytes.NewReader(body))
	if err != nil {
		return "", fmt.Errorf("build create-task request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.do(req)
	if err != nil {
		return "", fmt.Errorf("create task: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		return "", fmt.Errorf("create task: unexpected status %s: %s", resp.Status, readBody(resp))
	}

	var out struct {
		ID string `json:"id"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return "", fmt.Errorf("decode task id: %w", err)
	}
	if out.ID == "" {
		return "", fmt.Errorf("create task: response did not include an id")
	}
	return out.ID, nil
}

// GetTask fetches the current status of a task via GET {base}/tasks/{id}.
// It requests the FULL view so the response carries the task's log set
// (stdout/stderr/exit_code/timing) — a MINIMAL/BASIC view omits those.
func (c *Client) GetTask(ctx context.Context, id string) (TaskStatus, error) {
	var out TaskStatus
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.url("tasks/"+id+"?view=FULL"), nil)
	if err != nil {
		return out, fmt.Errorf("build get-task request: %w", err)
	}

	resp, err := c.do(req)
	if err != nil {
		return out, fmt.Errorf("get task %s: %w", id, err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return out, fmt.Errorf("get task %s: unexpected status %s: %s", id, resp.Status, readBody(resp))
	}

	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return out, fmt.Errorf("decode task status: %w", err)
	}
	return out, nil
}

// ListTasks returns the tasks the server holds, applying the optional filter
// (name prefix, tag equality, pagination). It always requests the FULL view so
// each task carries its log set. Callers follow NextPageToken until it is
// empty. Turbine uses this to discover a run's nested tasks.
func (c *Client) ListTasks(ctx context.Context, filter ListTasksFilter) (ListTasksResponse, error) {
	var out ListTasksResponse

	values := url.Values{}
	values.Set("view", "FULL")
	if filter.NamePrefix != "" {
		values.Set("name_prefix", filter.NamePrefix)
	}
	if filter.PageSize > 0 {
		values.Set("page_size", strconv.FormatInt(int64(filter.PageSize), 10))
	}
	if filter.PageToken != "" {
		values.Set("page_token", filter.PageToken)
	}
	for k, v := range filter.Tags {
		values.Add("tag_key", k)
		values.Add("tag_value", v)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.url("tasks?"+values.Encode()), nil)
	if err != nil {
		return out, fmt.Errorf("build list-tasks request: %w", err)
	}
	resp, err := c.do(req)
	if err != nil {
		return out, fmt.Errorf("list tasks: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return out, fmt.Errorf("list tasks: unexpected status %s: %s", resp.Status, readBody(resp))
	}

	var page struct {
		Tasks         []*TaskStatus `json:"tasks"`
		NextPageToken string        `json:"next_page_token,omitempty"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&page); err != nil {
		return out, fmt.Errorf("decode list-tasks: %w", err)
	}
	out.Tasks = page.Tasks
	out.NextPageToken = page.NextPageToken
	return out, nil
}

// do issues a request through the client's HTTP transport (falling back to
// http.DefaultClient when unset).
func (c *Client) do(req *http.Request) (*http.Response, error) {
	hc := c.HTTPClient
	if hc == nil {
		hc = http.DefaultClient
	}
	return hc.Do(req)
}

// url joins the base URL, the API path prefix, and a relative sub-path
// (e.g. "tasks" or "tasks/<id>").
func (c *Client) url(subpath string) string {
	return c.BaseURL + "/" + APIPath + "/" + subpath
}

// readBody reads and stringifies an HTTP response body for error messages.
func readBody(resp *http.Response) string {
	var buf bytes.Buffer
	_, _ = buf.ReadFrom(resp.Body)
	return buf.String()
}

func normalizeTask(task *Task) {
	if task == nil {
		return
	}
	for i := range task.Executors {
		if task.Executors[i].Command == nil {
			task.Executors[i].Command = []string{"/usr/local/bin/turbine-nextflow-entrypoint"}
		}
	}
}

func trimTrailingSlash(s string) string {
	for len(s) > 0 && s[len(s)-1] == '/' {
		s = s[:len(s)-1]
	}
	return s
}
