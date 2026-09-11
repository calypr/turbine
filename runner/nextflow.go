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
	"time"

	"github.com/calypr/turbine/apigen/server/wes"
	"github.com/calypr/turbine/config"
	"github.com/calypr/turbine/internal/tesclient"
)

// Default work/output directories passed to the Nextflow runner image. They match
// the runner entrypoint's defaults and the image's VOLUME declarations.
const (
	defaultNxfWork = "/nf-work"
	defaultNxfOut  = "/nf-out"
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
	// tes submits tasks to the TES server.
	tes *tesclient.Client
}

// NewNextflowRunner builds a NextflowRunner from its config and the global TES
// endpoint (config.TesServer). The runner submits its workflow task to that
// Funnel/TES server.
func NewNextflowRunner(conf config.NextflowConfig, tesEndpoint string) *NextflowRunner {
	return &NextflowRunner{
		VersionString: "latest",
		Image:         conf.Image,
		TesEndpoint:   tesEndpoint,
		tes:           tesclient.NewClient(tesEndpoint),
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
	return r.tes.CreateTask(context.Background(), r.buildTask(task))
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

// buildTask assembles the TES task whose single executor is the Nextflow runner.
// It mirrors the JSON in runners/nextflow/README.md and the env contract of
// runners/nextflow/entrypoint.sh.
func (r *NextflowRunner) buildTask(task wes.RunRequest) tesclient.Task {
	env := map[string]string{
		"TES_ENDPOINT": r.TesEndpoint,
		"WORKFLOW_URL": task.WorkflowUrl,
		"NXF_WORK":     defaultNxfWork,
		"NXF_OUT":      defaultNxfOut,
	}
	if task.WorkflowEngineVersion != nil && *task.WorkflowEngineVersion != "" {
		env["WORKFLOW_REVISION"] = *task.WorkflowEngineVersion
	}
	if task.WorkflowParams != nil {
		if b, err := json.Marshal(*task.WorkflowParams); err == nil {
			env["WORKFLOW_PARAMS"] = string(b)
		}
	}

	ignoreErr := false
	return tesclient.Task{
		Executors: []tesclient.Executor{
			{
				Image:       r.Image,
				Env:         env,
				IgnoreError: &ignoreErr,
			},
		},
		Tags: map[string]string{
			"turbine/workflow_engine": "nextflow",
		},
	}
}
