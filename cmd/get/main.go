package get

import (
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strings"

	generated_wes "github.com/calypr/turbine/apigen/client/wes"
	"github.com/calypr/turbine/internal/wesclient"
	"github.com/spf13/cobra"
)

var Cmd = &cobra.Command{
	Use:   "get RUN_ID [RUN_ID...]",
	Short: "Get the status and full log of one or more workflow runs",
	Long: `Get the status of one or more workflow runs.

By default this fetches the full run log (GET /runs/{run_id}): the run's
state, its top-level run_log (stdout/stderr, exit code, timing), and one
entry per workflow step in task_logs — the per-step stdout/stderr and exit
code that show *why* a run ended in an error state like EXECUTOR_ERROR.

Pass --status to fetch only the minimal status (GET /runs/{run_id}/status:
run_id + state), which is what a poller needs.`,
	Args: cobra.MinimumNArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))
		slog.SetDefault(logger)

		baseURL, _ := cmd.Flags().GetString("server")
		statusOnly, _ := cmd.Flags().GetBool("status")
		client, err := wesclient.NewClient(baseURL)
		if err != nil {
			return fmt.Errorf("create WES client: %w", err)
		}

		var firstErr error
		for i, runID := range args {
			if i > 0 {
				fmt.Println()
			}
			if statusOnly {
				err = fetchStatus(cmd, client, baseURL, runID)
			} else {
				err = fetchRunLog(cmd, client, baseURL, runID)
			}
			if err != nil && firstErr == nil {
				firstErr = err
			}
		}
		return firstErr
	},
}

// fetchRunLog retrieves the full run log (state + run_log + task_logs) via
// GET /runs/{run_id} and prints it as pretty JSON.
func fetchRunLog(cmd *cobra.Command, client *generated_wes.Client, baseURL, runID string) error {
	slog.Info("Fetching run log", "server", baseURL, "run_id", runID)

	resp, err := client.GetRunLog(cmd.Context(), runID)
	if err != nil {
		return fmt.Errorf("get run log: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("read response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("server returned %s: %s", resp.Status, strings.TrimSpace(string(body)))
	}

	var out generated_wes.RunLog
	if err := json.Unmarshal(body, &out); err != nil {
		return fmt.Errorf("decode run log: %w", err)
	}

	fmt.Println(jsonIndent(out))
	return nil
}

// fetchStatus retrieves the minimal run status (run_id + state) via
// GET /runs/{run_id}/status and prints it as pretty JSON.
func fetchStatus(cmd *cobra.Command, client *generated_wes.Client, baseURL, runID string) error {
	slog.Info("Fetching run status", "server", baseURL, "run_id", runID)

	resp, err := client.GetRunStatus(cmd.Context(), runID)
	if err != nil {
		return fmt.Errorf("get run status: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("read response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("server returned %s: %s", resp.Status, strings.TrimSpace(string(body)))
	}

	var out generated_wes.RunStatus
	if err := json.Unmarshal(body, &out); err != nil {
		return fmt.Errorf("decode run status: %w", err)
	}

	fmt.Println(jsonIndent(out))
	return nil
}

// jsonIndent renders a value as pretty-printed JSON.
func jsonIndent(v any) string {
	buf, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return fmt.Sprintf("%v", v)
	}
	return string(buf)
}

func init() {
	Cmd.Flags().Bool("status", false, "Show only the minimal run status (run_id + state) via GET /runs/{run_id}/status, instead of the full log (default)")
}
