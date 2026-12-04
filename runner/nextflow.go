package runner

// The Nextflow runner is designed to execute Nextflow workflows.
// It will execute Nextflow workflows using the specified Docker image. The work will
// be sent to the configured TES server. The image should be a nextflow runner image
// that includes the Nextflow binary and the GA4GH TES configuration. The server
// will be told the URL of the TES server to which it should send the workflow execution requests.

import (
	"context"
	"encoding/json"
	"fmt"
	"path"
	"strings"
	"time"

	"github.com/calypr/turbine/apigen/server/wes"
	"github.com/calypr/turbine/config"
	"github.com/calypr/turbine/internal/tesclient"
)

// Container paths for the Nextflow runner (manager task) I/O under the v3
// (full recursive, S3-backed) model. All are rooted at /turbine:
//
//   - /turbine/pipeline  DIRECTORY input  (Funnel materializes the s3:// workflow dir here, ro)
//   - /turbine/outputs   DIRECTORY output (publishDir writes here; Funnel uploads to S3, rw)
//   - /turbine/scratch   Nextflow's own launch state — cwd, $TMPDIR, plugin/
//     secrets cache, staged config (rw temp volume, declared in Task.Volumes)
//   - /turbine/work      Nextflow -work-dir; local fallback only (rw temp
//     volume) when no S3 output destination is configured — the nested-task
//     path mismatch documented in nest-execution-plan.md applies to this
//     fallback. When S3 output IS configured, NXF_WORK is instead an s3://
//     URL (see S3Config.RunWorkDir) and this path/volume is unused.
//
// Funnel's docker driver runs the container with --read-only, so only declared
// volumes (inputs/outputs above) plus /tmp are writable. /turbine/scratch and
// (when used) /turbine/work are neither a declared input nor output, so they
// are added to Task.Volumes to get a rw mount.
const (
	// ContainerPipelinePath is where Funnel materializes the s3:// workflow for
	// the manager to `nextflow run` from (a DIRECTORY input).
	ContainerPipelinePath = "/turbine/pipeline"
	// ContainerOutPath is where Nextflow's publishDir/--outdir lands the
	// workflow's emitted artifacts (a DIRECTORY output Funnel uploads to S3).
	ContainerOutPath = "/turbine/outputs"
	// ContainerScratchPath is Nextflow's own local launch-state dir (NXF_LOCAL_SCRATCH).
	ContainerScratchPath = "/turbine/scratch"
	// ContainerWorkPath is Nextflow's -work-dir when no S3 output destination
	// is configured (local fallback; see the const block comment above).
	ContainerWorkPath = "/turbine/work"
)

// NextflowRunner is an engine runner. It dispatches a Nextflow workflow by
// submitting a single top-level TES task to a Funnel server: the task's executor
// is the Nextflow runner image, which runs the workflow with the nf-ga4gh plugin
// (its steps are themselves dispatched back to Funnel).
type NextflowRunner struct {
	// VersionString is the advertised Nextflow version.
	VersionString string
	// Image is the runner image (e.g. quay.io/calypr/turbine-nextflow:latest).
	Image string
	// TesEndpoint is the Funnel/TES URL the task's executor talks to.
	TesEndpoint string
	// TesRunnerEndpoint is the TES server address from the runner's perspective.
	TesRunnerEndpoint string
	// S3 carries the credentials/endpoint the runner uses to resolve s3://
	// workflow URLs and inputs. Zero value (empty AccessKey) means no S3.
	S3 config.S3Config
	// tes submits tasks to the TES server.
	tes *tesclient.Client
}

// NewNextflowRunner builds a NextflowRunner from its config, the global TES
// endpoint (config.TesServer), and the shared S3 config. The runner submits its
// workflow task to that Funnel/TES server; s3 optionally seeds NXF_S3_* env the
// executor uses to pull s3:// workflows and inputs (see the entrypoint contract
// in runner_images/nextflow/entrypoint.sh).
func NewNextflowRunner(conf config.NextflowConfig, tes config.TesConfig, s3 config.S3Config) *NextflowRunner {
	return &NextflowRunner{
		VersionString:     "latest",
		Image:             conf.Image,
		TesEndpoint:       tes.Endpoint,
		TesRunnerEndpoint: tes.RunnerEndpoint,
		S3:                s3,
		tes:               tesclient.NewClient(tes.Endpoint),
	}
}

func (r *NextflowRunner) Version() string {
	return r.VersionString
}

// SetVersion overrides the advertised Nextflow version.
func (r *NextflowRunner) SetVersion(v string) {
	if v != "" {
		r.VersionString = v
	}
}

// Setup validates that the runner has an image and a TES endpoint. It does not
// contact the server.
func (r *NextflowRunner) Setup() error {
	if r.Image == "" {
		return fmt.Errorf("nextflow runner: missing workflow image")
	}
	if r.TesEndpoint == "" {
		return fmt.Errorf("nextflow runner: missing TES endpoint")
	}
	return nil
}

// RunTask builds a single top-level TES task from a WES run request and submits
// it to the TES server, returning the new task id.
func (r *NextflowRunner) RunTask(task wes.RunRequest) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	return r.tes.CreateTask(ctx, r.buildTask(task))
}

func (r *NextflowRunner) LookupDispatch(token string) (string, error) {
	return lookupTESDispatch(r.tes, token)
}

// Status reports the WES state of the TES task identified by backendID by
// querying the runner's TES server and mapping its status to a WES state.
func (r *NextflowRunner) Status(backendID string) (wes.State, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	status, err := r.tes.GetTask(ctx, backendID)
	if err != nil {
		return wes.UNKNOWN, err
	}
	return MapTESStatus(status.Status), nil
}

// Logs returns the run's top-level log (the manager task's stdout/stderr/
// exit/timing) and its per-task logs (one per nested TES task that carries the
// turbine.run_id tag). The manager task is the Nextflow run; nested tasks are
// the workflow steps dispatched via the nf-ga4gh TES executor.
func (r *NextflowRunner) Logs(managerID string, runID string) (wes.Log, []wes.TaskLog, error) {
	h := &tesLogsHelper{tes: r.tes}
	return h.Logs(managerID, runID)
}

// buildTask assembles the top-level TES task whose single executor is the
// Nextflow manager. It mirrors the env contract in runner_images/nextflow/entrypoint.sh
// and adds the v3 TES I/O declarations (Inputs/Outputs) that Funnel uses to
// materialize the s3:// workflow and copy out s3:// results.
//
// Layout (container-side, all under /turbine):
//   - /turbine/pipeline           DIRECTORY input, when workflow_url is a
//     directory prefix (Funnel downloads the s3:// workflow tree here, ro)
//   - /turbine/pipeline/<name>    FILE input, when workflow_url is a single
//     object (e.g. main.nf); Funnel downloads it straight to that path
//   - /turbine/outputs   DIRECTORY output (publishDir writes the workflow artifacts here;
//     Funnel uploads to s3://<OutputBucket>/<OutputPrefix>/runs/<runID>/)
//   - /turbine/work      Nextflow -work-dir  (rw volume declared on Task.Volumes)
//
// WORKFLOW_URL, NXF_WORK, NXF_OUT env vars are set to those container paths so
// the runner container (and Nextflow) reads/writes the Funnel-managed dirs.
func (r *NextflowRunner) buildTask(task wes.RunRequest) tesclient.Task {
	workflowPath := ContainerPipelinePath
	workflowType := "DIRECTORY"
	if isS3URL(task.WorkflowUrl) {
		// A workflow_url pointing at a single object (e.g.
		// s3://bucket/pipeline/main.nf) must be declared as a FILE input placed
		// at the exact container path. Funnel's DIRECTORY input handling lists
		// the URL as a prefix; when the "prefix" is actually the full object key
		// (no trailing content to trim), it degenerates and materializes the
		// file under a mangled path built from the whole URL instead of just the
		// object's basename — so declaring it as FILE (which downloads straight
		// to Path, no listing) sidesteps that. A trailing-slash / extensionless
		// workflow_url is treated as a real directory prefix (a multi-file
		// pipeline) and keeps the DIRECTORY behavior.
		if isSingleObjectURL(task.WorkflowUrl) {
			workflowPath = ContainerPipelinePath + "/" + path.Base(task.WorkflowUrl)
			workflowType = "FILE"
		} else {
			workflowPath = ContainerPipelinePath
			workflowType = "DIRECTORY"
		}
	}
	env := map[string]string{
		"TES_ENDPOINT":      r.TesEndpoint,
		"WORKFLOW_URL":      workflowPath,
		"NXF_LOCAL_SCRATCH": ContainerScratchPath,
		"NXF_OUT":           ContainerOutPath,
	}
	// The WES run id, when present, is rendered into the TES executor config
	// as `tes.tags { "turbine.run_id" = "<runID>" }` (see the entrypoint's
	// __TES_TAGS__ placeholder) so the nested tasks it submits carry the tag.
	// Turbine then enumerates them via ListTasks filtered on that tag to
	// build the run's task_logs.
	if runID := runIDFromTask(task); runID != "" {
		env["TURBINE_RUN_ID"] = runID
	}
	// The Nextflow executor talks to TES from inside its container, so prefer
	// the container-view address (RunnerEndpoint, e.g. host.docker.internal).
	if r.TesRunnerEndpoint != "" {
		env["TES_ENDPOINT"] = r.TesRunnerEndpoint
	}
	// Nextflow's own -work-dir. An s3:// work dir is required for any workflow
	// whose nf-ga4gh-dispatched nested TES tasks must be resolvable by Funnel
	// across hosts (see nest-execution-plan.md); it is only available when an
	// S3 output destination is configured. Otherwise fall back to a local
	// volume, which works only for single-process workflows (no nested tasks).
	workDir := r.S3.RunWorkDir(runIDFromTask(task))
	if workDir != "" {
		env["NXF_WORK"] = workDir
	} else {
		env["NXF_WORK"] = ContainerWorkPath
	}
	if r.S3.AccessKey != "" && r.S3.Endpoint != "" {
		region := r.S3.Region
		if region == "" {
			region = "us-east-1"
		}
		// The runner container reaches S3 via the container-view address
		// (RunnerEndpoint, e.g. host.docker.internal); fall back to the host
		// Endpoint when the runner endpoint is unset. Mirrors the Sprocket runner.
		if r.S3.RunnerEndpoint != "" {
			env["NXF_S3_ENDPOINT"] = r.S3.RunnerEndpoint
		} else {
			env["NXF_S3_ENDPOINT"] = r.S3.Endpoint
		}
		env["NXF_S3_ACCESS_KEY"] = r.S3.AccessKey
		env["NXF_S3_SECRET_KEY"] = r.S3.SecretKey
		env["NXF_S3_REGION"] = region
	}
	if task.WorkflowEngineVersion != nil && *task.WorkflowEngineVersion != "" {
		env["WORKFLOW_REVISION"] = *task.WorkflowEngineVersion
	}
	if task.WorkflowParams != nil {
		if b, err := json.Marshal(*task.WorkflowParams); err == nil {
			env["WORKFLOW_PARAMS"] = string(b)
		}
	}

	// Task-level TES I/O declarations (task-level, not per-executor, per GA4GH
	// TES v1.2). Funnel's FileMapper requires every declared input/output path to
	// be a subpath of Funnel's Worker.WorkDir (see file_mapper.go:HostPath).
	var inputs []tesclient.Input
	var outputs []tesclient.Output

	if isS3URL(task.WorkflowUrl) {
		inputs = append(inputs, tesclient.Input{
			URL:  task.WorkflowUrl,
			Path: workflowPath,
			Type: workflowType,
		})
	}

	if dest := r.S3.RunOutputDir(runIDFromTask(task)); dest != "" {
		outputs = append(outputs, tesclient.Output{
			URL:  dest,
			Path: ContainerOutPath,
			Type: "DIRECTORY",
		})
	}

	// /turbine/scratch (and, when NXF_WORK falls back to local, /turbine/work)
	// are neither a declared input nor output, so under Funnel's --read-only
	// container they would be read-only unless explicitly added as (writable)
	// volumes. The TES spec models volumes as an array of container mount path
	// strings; the server initializes each as an empty rw dir.
	volumes := []string{ContainerScratchPath}
	if workDir == "" {
		volumes = append(volumes, ContainerWorkPath)
	}

	ignoreErr := false
	return tesclient.Task{
		Executors: []tesclient.Executor{
			{Image: r.Image, Command: []string{"/usr/local/bin/turbine-nextflow-entrypoint"}, Env: env, IgnoreError: &ignoreErr},
		},
		Inputs:  inputs,
		Outputs: outputs,
		Volumes: volumes,
		Tags:    tagsFromPtr(task.Tags),
	}
}

// runIDFromTask reads the WES run id from the Tags side-channel. The WES
// request itself does not carry its own id (it is minted by db.AddRun after
// the request arrives); watcher.submit sets RunIDTag on the request's Tags
// before dispatch.
func runIDFromTask(task wes.RunRequest) string {
	tags := tagsFromPtr(task.Tags)
	if tags == nil {
		return ""
	}
	return tags[RunIDTag]
}

// tagsFromPtr dereferences a WES Tag pointer (the apigen model wraps Tags in a
// pointer) into a plain map (nil-safe).
func tagsFromPtr(m *map[string]string) map[string]string {
	if m == nil {
		return nil
	}
	return *m
}

// OutputDirFor returns the s3:// URL the run with the given id will have its
// published workflow outputs copied to ("" when the output destination is not
// configured). It is the single source of truth for the output location and is
// shared between the dispatch side (the TES task output declaration in
// buildTask) and the WES GetRunLog handler that reports it to the caller.
func (r *NextflowRunner) OutputDirFor(runID string) string {
	return r.S3.RunOutputDir(runID)
}

// isS3URL reports whether url is an s3:// object-store URL.
func isS3URL(url string) bool {
	return len(url) >= 5 && url[:5] == "s3://"
}

// isSingleObjectURL reports whether an s3:// workflow_url identifies a single
// object (e.g. "s3://bucket/pipeline/main.nf") as opposed to a directory
// prefix (e.g. "s3://bucket/pipeline" or "s3://bucket/pipeline/"). It uses the
// presence of a file extension on the final path segment as the heuristic,
// since S3 has no real directories.
func isSingleObjectURL(url string) bool {
	if strings.HasSuffix(url, "/") {
		return false
	}
	return strings.Contains(path.Base(url), ".")
}
