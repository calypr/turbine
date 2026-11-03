package runner

// The Sprocket runner executes Sprocket WDL 1.3 workflows. It dispatches a
// single top-level TES task to the configured Funnel/TES server whose executor
// is the Sprocket runner image. Inside that container, `sprocket run` is
// invoked with a generated sprocket.toml that points its own TES backend at the
// same Funnel server, so each WDL task step is itself dispatched back through
// TES. Turbine declares the top-level I/O (the s3:// workflow as input, the
// run's output dir as output) exactly like the Nextflow runner.
//
// This mirrors runner/nextflow.go: the differences are the executor image
// entrypoint, the container scratch path, and the SPROCKET_* env contract the
// entrypoint (runner_images/sprocket/entrypoint.sh) consumes.

import (
	"context"
	"encoding/json"
	"fmt"
	"path"
	"time"

	"github.com/calypr/turbine/apigen/server/wes"
	"github.com/calypr/turbine/config"
	"github.com/calypr/turbine/internal/tesclient"
)

// Container paths for the Sprocket runner (manager task) I/O, all rooted at
// /turbine (shared with the Nextflow runner — they are generic Turbine
// conventions, not engine-specific):
//
//   - /turbine/pipeline  DIRECTORY/FILE input (Funnel materializes the s3://
//     workflow here, ro)
//   - /turbine/outputs   DIRECTORY output (Sprocket writes the workflow's
//     declared outputs here; Funnel uploads to S3, rw)
//   - /turbine/scratch   Sprocket's own local launch-state + staged
//     sprocket.toml/params dir (rw temp volume, declared in Task.Volumes)
const (
	// SprocketPipelinePath is where Funnel materializes the s3:// workflow for
	// the manager to `sprocket run` from (a DIRECTORY or FILE input).
	SprocketPipelinePath = "/turbine/pipeline"
	// SprocketOutPath is where Sprocket writes the workflow's emitted outputs
	// (a DIRECTORY output Funnel uploads to S3).
	SprocketOutPath = "/turbine/outputs"
	// SprocketScratchPath is Sprocket's own local scratch dir: cwd, the
	// generated sprocket.toml, the params source, and its run state.
	SprocketScratchPath = "/turbine/scratch"
)

// SprocketRunner is an engine runner. It dispatches a Sprocket WDL workflow by
// submitting a single top-level TES task to a Funnel server: the task's executor
// is the Sprocket runner image, which runs `sprocket run` with a generated
// sprocket.toml whose own TES backend targets the same Funnel server.
type SprocketRunner struct {
	// VersionString is the advertised Sprocket version.
	VersionString string
	// Image is the runner image (e.g. ghcr.io/stjude-rust-labs/sprocket:...).
	Image string
	// TesEndpoint is the Funnel/TES URL the task's executor talks to.
	TesEndpoint string
	// TesRunnerEndpoint is the TES server address from the runner's perspective.
	TesRunnerEndpoint string
	// S3 carries the credentials/endpoint the runner uses to resolve s3://
	// workflow URLs and to configure Sprocket's own S3 storage. Zero value
	// (empty AccessKey) means no S3.
	S3 config.S3Config
	// tes submits tasks to the TES server.
	tes *tesclient.Client
}

// NewSprocketRunner builds a SprocketRunner from its config, the global TES
// endpoint (config.TesServer), and the shared S3 config. The runner submits its
// workflow task to that Funnel/TES server; s3 optionally seeds SPROCKET_S3_*
// env the executor uses to configure Sprocket's own S3 storage (see the
// entrypoint contract in runner_images/sprocket/entrypoint.sh).
func NewSprocketRunner(conf config.SprocketConfig, tes config.TesConfig, s3 config.S3Config) *SprocketRunner {
	return &SprocketRunner{
		VersionString:     "latest",
		Image:             conf.Image,
		TesEndpoint:       tes.Endpoint,
		TesRunnerEndpoint: tes.RunnerEndpoint,
		S3:                s3,
		tes:               tesclient.NewClient(tes.Endpoint),
	}
}

func (r *SprocketRunner) Version() string {
	return r.VersionString
}

// SetVersion overrides the advertised Sprocket version.
func (r *SprocketRunner) SetVersion(v string) {
	if v != "" {
		r.VersionString = v
	}
}

// Setup validates that the runner has an image and a TES endpoint. It does not
// contact the server.
func (r *SprocketRunner) Setup() error {
	if r.Image == "" {
		return fmt.Errorf("sprocket runner: missing workflow image")
	}
	if r.TesEndpoint == "" {
		return fmt.Errorf("sprocket runner: missing TES endpoint")
	}
	return nil
}

// RunTask builds a single top-level TES task from a WES run request and submits
// it to the TES server, returning the new task id.
func (r *SprocketRunner) RunTask(task wes.RunRequest) (string, error) {
	return r.tes.CreateTask(context.Background(), r.buildTask(task))
}

// Status reports the WES state of the TES task identified by backendID by
// querying the runner's TES server and mapping its status to a WES state.
func (r *SprocketRunner) Status(backendID string) (wes.State, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	status, err := r.tes.GetTask(ctx, backendID)
	if err != nil {
		return wes.UNKNOWN, err
	}
	return MapTESStatus(status.Status), nil
}

// buildTask assembles the top-level TES task whose single executor is the
// Sprocket manager. It mirrors the env contract in
// runner_images/sprocket/entrypoint.sh and adds the TES I/O declarations (Inputs/
// Outputs) that Funnel uses to materialize the s3:// workflow and copy out
// s3:// results — identical in shape to the Nextflow runner's buildTask.
//
// Layout (container-side, all under /turbine):
//   - /turbine/pipeline           DIRECTORY input, when workflow_url is a
//     directory prefix (Funnel downloads the s3:// workflow tree here, ro)
//   - /turbine/pipeline/<name>    FILE input, when workflow_url is a single
//     object (e.g. hello_world.wdl); Funnel downloads it straight to that path
//   - /turbine/outputs            DIRECTORY output (Sprocket writes the
//     workflow's declared outputs here; Funnel uploads to
//     s3://<OutputBucket>/<OutputPrefix>/runs/<runID>/)
//   - /turbine/scratch            Sprocket's local scratch (rw volume on
//     Task.Volumes)
//
// WORKFLOW_URL, SPROCKET_OUTPUT_DIR, and SPROCKET_SCRATCH are set to those
// container paths so the runner container (and Sprocket) reads/writes the
// Funnel-managed dirs.
func (r *SprocketRunner) buildTask(task wes.RunRequest) tesclient.Task {
	workflowPath := SprocketPipelinePath
	workflowType := "DIRECTORY"
	if isS3URL(task.WorkflowUrl) {
		// A workflow_url pointing at a single object (e.g.
		// s3://bucket/pipeline/hello_world.wdl) must be declared as a FILE input
		// placed at the exact container path. Funnel's DIRECTORY input handling
		// lists the URL as a prefix; when the "prefix" is actually the full
		// object key it degenerates and materializes the file under a mangled
		// path. Declaring it as FILE (which downloads straight to Path, no
		// listing) sidesteps that. A trailing-slash / extensionless
		// workflow_url is treated as a real directory prefix and keeps the
		// DIRECTORY behavior.
		if isSingleObjectURL(task.WorkflowUrl) {
			workflowPath = SprocketPipelinePath + "/" + path.Base(task.WorkflowUrl)
			workflowType = "FILE"
		} else {
			workflowPath = SprocketPipelinePath
			workflowType = "DIRECTORY"
		}
	}

	env := map[string]string{
		"TES_ENDPOINT":        r.TesEndpoint,
		"WORKFLOW_URL":        workflowPath,
		"SPROCKET_OUTPUT_DIR": SprocketOutPath,
		"SPROCKET_SCRATCH":    SprocketScratchPath,
	}
	if r.TesRunnerEndpoint != "" {
		env["TES_ENDPOINT"] = r.TesRunnerEndpoint
	}

	if r.S3.AccessKey != "" && r.S3.Endpoint != "" {
		region := r.S3.Region
		if region == "" {
			region = "us-east-1"
		}
		if r.S3.RunnerEndpoint != "" {
			env["SPROCKET_S3_ENDPOINT"] = r.S3.RunnerEndpoint
		} else {
			env["SPROCKET_S3_ENDPOINT"] = r.S3.Endpoint
		}
		env["SPROCKET_S3_ACCESS_KEY"] = r.S3.AccessKey
		env["SPROCKET_S3_SECRET_KEY"] = r.S3.SecretKey
		env["SPROCKET_S3_REGION"] = region
	}

	// SPROCKET_WORK_DIR is the run-scoped S3 root (s3://<bucket>/<prefix>/work/
	// <runID>/) the entrypoint uses to point Sprocket's TES backend at its
	// inputs/outputs URLs. Funnel (the TES server) stages each WDL task step's
	// inputs/outputs under this prefix, so it must be the same S3 root Turbine
	// uses for its own I/O — the shared OutputBucket/OutputPrefix. Empty when
	// the bucket or run id is unconfigured; the entrypoint then falls back to a
	// local work dir and runs Sprocket's steps on the local TES backend.
	if workDir := r.S3.RunWorkDir(runIDFromTask(task)); workDir != "" {
		env["SPROCKET_WORK_DIR"] = workDir
	}

	if task.WorkflowEngineVersion != nil && *task.WorkflowEngineVersion != "" {
		env["WORKFLOW_REVISION"] = *task.WorkflowEngineVersion
	}
	if task.WorkflowParams != nil {
		if b, err := json.Marshal(*task.WorkflowParams); err == nil {
			env["WORKFLOW_PARAMS"] = string(b)
		}
	}
	env["DEBUG"] = "true"

	// Task-level TES I/O declarations (task-level, not per-executor, per GA4GH
	// TES v1.2). Funnel's FileMapper requires every declared input/output path
	// to be a subpath of Funnel's Worker.WorkDir (see file_mapper.go:HostPath).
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
			Path: SprocketOutPath,
			Type: "DIRECTORY",
		})
	}

	// /turbine/scratch is neither a declared input nor output, so under
	// Funnel's --read-only container it would be read-only unless explicitly
	// added as a (writable) volume. The TES spec models volumes as an array of
	// container mount path strings; the server initializes each as an empty rw
	// dir.
	volumes := []string{SprocketScratchPath}

	ignoreErr := false
	return tesclient.Task{
		Executors: []tesclient.Executor{
			{Image: r.Image, Command: []string{"/usr/local/bin/turbine-sprocket-entrypoint"}, Env: env, IgnoreError: &ignoreErr},
		},
		Inputs:  inputs,
		Outputs: outputs,
		Volumes: volumes,
		Tags:    tagsFromPtr(task.Tags),
	}
}

// OutputDirFor returns the s3:// URL the run with the given id will have its
// published workflow outputs copied to ("" when the output destination is not
// configured). It is the single source of truth for the output location and is
// shared between the dispatch side (the TES task output declaration in
// buildTask) and the WES GetRunLog handler that reports it to the caller.
func (r *SprocketRunner) OutputDirFor(runID string) string {
	return r.S3.RunOutputDir(runID)
}
