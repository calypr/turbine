package submit

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"mime/multipart"
	"net/http"
	"os"

	generated_wes "github.com/calypr/turbine/apigen/client/wes"
	"github.com/calypr/turbine/internal/wesclient"
	"github.com/spf13/cobra"
)

// options captures the flag-driven inputs for a workflow submission.
type options struct {
	workflowType          string
	workflowTypeVersion   string
	workflowURL           string
	workflowParams        string
	tags                  string
	workflowEngine        string
	workflowEngineVersion string
	workflowEngineParams  string
}

// flags holds the bound flag values; optsFromFlags snapshots them for testing.
var flags options

var Cmd = &cobra.Command{
	Use:     "submit",
	Aliases: []string{"submit"},
	Short:   "Submit a workflow request",
	RunE: func(cmd *cobra.Command, args []string) error {
		logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))
		slog.SetDefault(logger)
		return run(cmd, optsFromFlags())
	},
}

func init() {
	f := Cmd.Flags()
	f.StringVar(&flags.workflowType, "workflow-type", "", "Workflow language type, e.g. CWL or WDL (required)")
	f.StringVar(&flags.workflowTypeVersion, "workflow-type-version", "", "Workflow language version, e.g. v1.2 (required)")
	f.StringVar(&flags.workflowURL, "workflow-url", "", "URL to the workflow file (required)")
	f.StringVar(&flags.workflowParams, "workflow-params", "", "JSON object of workflow input parameters")
	f.StringVar(&flags.tags, "tags", "", "JSON object of key-value tags")
	f.StringVar(&flags.workflowEngine, "workflow-engine", "", "Workflow engine, e.g. cromwell")
	f.StringVar(&flags.workflowEngineVersion, "workflow-engine-version", "", "Workflow engine version")
	f.StringVar(&flags.workflowEngineParams, "workflow-engine-parameters", "", "JSON object of engine-specific parameters")

	_ = Cmd.MarkFlagRequired("workflow-type")
	_ = Cmd.MarkFlagRequired("workflow-type-version")
	_ = Cmd.MarkFlagRequired("workflow-url")
}

// optsFromFlags snapshots the current flag values.
func optsFromFlags() options { return flags }

func run(cmd *cobra.Command, o options) error {
	baseURL, _ := cmd.Flags().GetString("server")
	client, err := wesclient.NewClient(baseURL)
	if err != nil {
		return fmt.Errorf("create WES client: %w", err)
	}

	body, contentType, err := buildMultipartBody(o)
	if err != nil {
		return fmt.Errorf("build request body: %w", err)
	}

	slog.Info("Submitting workflow", "server", baseURL, "workflow_type", o.workflowType)

	resp, err := client.RunWorkflowWithBody(cmd.Context(), contentType, body)
	if err != nil {
		return fmt.Errorf("run workflow: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("server returned %s", resp.Status)
	}

	var id generated_wes.RunId
	if err := json.NewDecoder(resp.Body).Decode(&id); err != nil {
		return fmt.Errorf("decode run id: %w", err)
	}
	if id.RunId == nil || *id.RunId == "" {
		return fmt.Errorf("server did not return a run_id")
	}

	slog.Info("Workflow submitted", "run_id", *id.RunId)
	fmt.Println(*id.RunId)
	return nil
}

func buildMultipartBody(o options) (*bytes.Buffer, string, error) {
	buf := &bytes.Buffer{}
	w := multipart.NewWriter(buf)

	fields := map[string]string{
		"workflow_type":              o.workflowType,
		"workflow_type_version":      o.workflowTypeVersion,
		"workflow_url":               o.workflowURL,
		"workflow_params":            o.workflowParams,
		"tags":                       o.tags,
		"workflow_engine":            o.workflowEngine,
		"workflow_engine_version":    o.workflowEngineVersion,
		"workflow_engine_parameters": o.workflowEngineParams,
	}
	for _, name := range []string{
		"workflow_type",
		"workflow_type_version",
		"workflow_url",
		"workflow_params",
		"tags",
		"workflow_engine",
		"workflow_engine_version",
		"workflow_engine_parameters",
	} {
		if v := fields[name]; v != "" {
			if err := w.WriteField(name, v); err != nil {
				return nil, "", err
			}
		}
	}
	if err := w.Close(); err != nil {
		return nil, "", err
	}
	return buf, w.FormDataContentType(), nil
}
