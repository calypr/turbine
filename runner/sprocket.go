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
	"strings"
	"time"

	"github.com/calypr/turbine/apigen/server/wes"
	"github.com/calypr/turbine/config"
	"github.com/calypr/turbine/internal/s3client"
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
//   - /turbine/config    FILE inputs (Funnel materializes the run's rendered
//     sprocket.toml and inputs.json here, ro)
//   - /turbine/scratch   Sprocket's own local launch-state dir (rw temp volume,
//     declared in Task.Volumes)
const (
	// SprocketPipelinePath is where Funnel materializes the s3:// workflow for
	// the manager to `sprocket run` from (a DIRECTORY or FILE input).
	SprocketPipelinePath = "/turbine/pipeline"
	// SprocketOutPath is where Sprocket writes the workflow's emitted outputs
	// (a DIRECTORY output Funnel uploads to S3).
	SprocketOutPath = "/turbine/outputs"
	// SprocketScratchPath is Sprocket's local scratch dir: cwd + TMPDIR (rw
	// temp volume).
	SprocketScratchPath = "/turbine/scratch"
	// SprocketConfigDir is where Turbine's rendered run config (sprocket.toml
	// and, when present, inputs.json) is materialized as FILE inputs.
	SprocketConfigDir = "/turbine/config"
	// SprocketConfigPath is the container path of the rendered sprocket.toml.
	SprocketConfigPath = SprocketConfigDir + "/sprocket.toml"
	// SprocketInputsPath is the container path of the rendered workflow inputs
	// JSON (declared as an input only when workflow_params are present).
	SprocketInputsPath = SprocketConfigDir + "/inputs.json"
)

// SprocketRunner is an engine runner. It dispatches a Sprocket WDL workflow by
// submitting a single top-level TES task to a Funnel server: the task's executor
// is the Sprocket runner image, which runs `sprocket run` against a sprocket.toml
// whose own TES backend targets the same Funnel server.
//
// Turbine (not the entrypoint) renders the run's sprocket.toml and the workflow
// inputs JSON, uploads both to the run's S3 work dir, and declares them as FILE
// inputs so Funnel materializes them into the container. This keeps the S3
// secrets (which live in the rendered config's [run.storage.s3.auth]) and the
// workflow params OUT of the TES task's env — and therefore out of Turbine's and
// Funnel's logs.
type SprocketRunner struct {
	// VersionString is the advertised Sprocket version.
	VersionString string
	// Image is the runner image (e.g. ghcr.io/stjude-rust-labs/sprocket:...).
	Image string
	// TesEndpoint is the Funnel/TES URL the task's executor talks to.
	TesEndpoint string
	// TesRunnerEndpoint is the TES server address from the runner's perspective.
	TesRunnerEndpoint string
	// S3 carries the credentials/endpoint/destination Turbine uses to upload
	// the run's rendered config + params and to declare the s3:// I/O.
	S3 config.S3Config
	// tes submits tasks to the TES server.
	tes *tesclient.Client
	// s3 uploads the run's rendered sprocket.toml + inputs.json to the run's
	// S3 work dir (nil-safe via methods; requires an S3 destination to be set).
	s3 *s3client.Client
}

// NewSprocketRunner builds a SprocketRunner from its config, the global TES
// endpoint (config.TesServer), and the shared S3 config. The runner submits its
// workflow task to that Funnel/TES server and uses the S3 access to upload the
// run's rendered config + params (see the entrypoint contract in
// runner_images/sprocket/entrypoint.sh).
func NewSprocketRunner(conf config.SprocketConfig, tes config.TesConfig, s3 config.S3Config) *SprocketRunner {
	return &SprocketRunner{
		VersionString:     "latest",
		Image:             conf.Image,
		TesEndpoint:       tes.Endpoint,
		TesRunnerEndpoint: tes.RunnerEndpoint,
		S3:                s3,
		tes:               tesclient.NewClient(tes.Endpoint),
		s3:                s3client.NewClient(s3),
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

// RunTask prepares and submits a single top-level TES task for a WES run.
//
// Before submitting it renders the run's sprocket.toml (including the S3 auth
// block that carries the secrets) and the workflow inputs JSON, uploads both to
// the run's S3 work dir, and records their s3:// URLs so buildTask can declare
// them as FILE inputs. This is what keeps the secrets and params out of the TES
// task env (and thus out of the logs). Sprocket therefore REQUIRES an S3 output
// destination (OutputBucket) and a run id to be configured; without them the
// config/params have nowhere to be uploaded and the run cannot be dispatched.
func (r *SprocketRunner) RunTask(task wes.RunRequest) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	runID := runIDFromTask(task)
	workDir := r.S3.RunWorkDir(runID)
	if workDir == "" {
		return "", fmt.Errorf("sprocket: run requires S3 (output_bucket) + a run id to upload config/params: bucket=%q runID=%q", r.S3.OutputBucket, runID)
	}

	// Parse s3://<bucket>/<key>/ into bucket + key.
	var bucket, workKey string
	if !strings.HasPrefix(workDir, "s3://") {
		return "", fmt.Errorf("sprocket: unexpected work dir %q (want s3://…)", workDir)
	}
	rest := strings.TrimPrefix(workDir, "s3://")
	bucket = rest
	if slash := strings.Index(rest, "/"); slash >= 0 {
		bucket = rest[:slash]
		workKey = strings.Trim(rest[slash+1:], "/")
	}

	if err := r.s3.EnsureBucket(ctx, bucket); err != nil {
		return "", fmt.Errorf("sprocket: ensure bucket %q: %w", bucket, err)
	}

	configKey := workKey + "/sprocket.toml"
	configURL := "s3://" + bucket + "/" + configKey
	toml := r.renderConfig(workDir)
	if err := r.s3.PutObject(ctx, bucket, configKey, "application/toml", []byte(toml)); err != nil {
		return "", fmt.Errorf("sprocket: upload config: %w", err)
	}

	var paramsKey, paramsURL string
	if task.WorkflowParams != nil {
		if b, err := json.Marshal(*task.WorkflowParams); err == nil {
			paramsKey = workKey + "/inputs.json"
			paramsURL = "s3://" + bucket + "/" + paramsKey
			if err := r.s3.PutObject(ctx, bucket, paramsKey, "application/json", b); err != nil {
				return "", fmt.Errorf("sprocket: upload inputs: %w", err)
			}
		}
	}

	id, err := r.tes.CreateTask(ctx, r.buildTask(task, configURL, paramsURL))
	if err != nil {
		return "", err
	}
	return id, nil
}

// renderConfig produces the minimal valid sprocket.toml for a TES backend
// pointing at r.TesEndpoint with the run's work dir as the I/O root, plus the
// S3 storage section (region + auth) that carries the credentials. The keys are
// the exact set Sprocket's TOML schema accepts (deny_unknown_fields): the
// rendered config is the minimal valid shape for a TES backend + S3 storage.
//
// The S3 endpoint is NOT expressed here — Sprocket's S3 config has no endpoint
// field; a non-AWS endpoint reaches Sprocket's cloud client only via the
// AWS_ENDPOINT_URL env var (see the entrypoint), which is non-secret.
func (r *SprocketRunner) renderConfig(workDir string) string {
	endpoint := r.TesEndpoint
	if r.TesRunnerEndpoint != "" {
		endpoint = r.TesRunnerEndpoint
	}
	// Ensure the I/O root ends in '/' (Sprocket requires a trailing slash).
	if !strings.HasSuffix(workDir, "/") {
		workDir += "/"
	}

	var b strings.Builder
	b.WriteString("[run]\n")
	b.WriteString("backend = \"default\"\n")
	b.WriteString("output_dir = \"" + SprocketOutPath + "\"\n\n")
	b.WriteString("[run.backends.default]\n")
	b.WriteString("type = \"tes\"\n")
	b.WriteString("url = \"" + endpoint + "\"\n")
	b.WriteString("inputs = \"" + workDir + "\"\n")
	b.WriteString("outputs = \"" + workDir + "\"\n")
	b.WriteString("insecure = true\n")

	b.WriteString("[server.engine.http]\ncache_dir = \"" + workDir + ".cache" + "\"\n")

	if r.S3.AccessKey != "" {
		region := r.S3.Region
		if region == "" {
			region = "us-east-1"
		}
		b.WriteString("\n[run.storage.s3]\n")
		b.WriteString("region = \"" + region + "\"\n\n")
		b.WriteString("[run.storage.s3.auth]\n")
		b.WriteString("access_key_id = \"" + r.S3.AccessKey + "\"\n")
		b.WriteString("secret_access_key = \"" + r.S3.SecretKey + "\"\n")
	}
	return b.String()
}

func (r *SprocketRunner) LookupDispatch(token string) (string, error) {
	return lookupTESDispatch(r.tes, token)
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

// Logs returns the run's top-level log (the manager task's stdout/stderr/
// exit/timing) and its per-task logs (one per nested TES task that carries the
// turbine.run_id tag). The manager task is the Sprocket WDL engine; nested
// tasks are the WDL tasks dispatched via Sprocket's TES backend.
func (r *SprocketRunner) Logs(managerID string, runID string) (wes.Log, []wes.TaskLog, error) {
	h := &tesLogsHelper{tes: r.tes}
	return h.Logs(managerID, runID)
}

// buildTask assembles the top-level TES task whose single executor is the
// Sprocket manager. configURL and paramsURL are the s3:// locations (set by
// RunTask) of the run's rendered sprocket.toml and inputs.json; they are
// declared as FILE inputs so Funnel materializes them at SprocketConfigPath /
// SprocketInputsPath, and their container paths are passed to the entrypoint
// via SPROCKET_CONFIG_PATH / SPROCKET_INPUTS_PATH.
//
// The executor env is deliberately secret-free: it carries only non-sensitive
// values (paths + the S3 endpoint/region, which Sprocket's TOML cannot express
// and which Sprocket's cloud client needs via AWS_ENDPOINT_URL /
// AWS_DEFAULT_REGION). The S3 credentials live in the rendered sprocket.toml's
// [run.storage.s3.auth], which is uploaded to S3 — never in this env.
//
// Layout (container-side, all under /turbine):
//   - /turbine/pipeline[/<name>]  DIRECTORY/FILE input (the s3:// workflow)
//   - /turbine/outputs            DIRECTORY output (Sprocket writes outputs;
//     Funnel uploads to the run's output dir)
//   - /turbine/config/sprocket.toml  FILE input (the rendered config)
//   - /turbine/config/inputs.json    FILE input (workflow params, if present)
//   - /turbine/scratch            rw volume (Sprocket's local scratch + cwd)
func (r *SprocketRunner) buildTask(task wes.RunRequest, configURL, paramsURL string) tesclient.Task {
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
		}
	}

	env := map[string]string{
		"TES_ENDPOINT":         r.TesEndpoint,
		"WORKFLOW_URL":         workflowPath,
		"SPROCKET_OUTPUT_DIR":  SprocketOutPath,
		"SPROCKET_SCRATCH":     SprocketScratchPath,
		"SPROCKET_CONFIG_PATH": SprocketConfigPath,
	}
	if r.TesRunnerEndpoint != "" {
		env["TES_ENDPOINT"] = r.TesRunnerEndpoint
	}

	// Non-secret S3 reachability: Sprocket's S3 config has no endpoint field, so
	// a non-AWS endpoint reaches its cloud client only via AWS_ENDPOINT_URL (set
	// by the entrypoint from SPROCKET_S3_ENDPOINT). SPROCKET_S3_REGION is passed
	// through for the same SDK. The container view of the endpoint is
	// RunnerEndpoint (blank => Endpoint).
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
		env["SPROCKET_S3_REGION"] = region
	}

	if paramsURL != "" {
		env["SPROCKET_INPUTS_PATH"] = SprocketInputsPath
	}

	if task.WorkflowEngineVersion != nil && *task.WorkflowEngineVersion != "" {
		env["WORKFLOW_REVISION"] = *task.WorkflowEngineVersion
	}
	// env["DEBUG"] = "true"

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

	// The rendered config (and, when present, the params) are FILE inputs —
	// Funnel downloads each straight to its container path, no listing.
	inputs = append(inputs, tesclient.Input{
		URL:  configURL,
		Path: SprocketConfigPath,
		Type: "FILE",
	})
	if paramsURL != "" {
		inputs = append(inputs, tesclient.Input{
			URL:  paramsURL,
			Path: SprocketInputsPath,
			Type: "FILE",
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
