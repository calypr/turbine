package list

import (
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"text/tabwriter"

	generated_wes "github.com/calypr/turbine/apigen/client/wes"
	"github.com/calypr/turbine/internal/wesclient"
	"github.com/spf13/cobra"
)

var Cmd = &cobra.Command{
	Use:     "list",
	Aliases: []string{"list"},
	Short:   "List workflow runs",
	RunE: func(cmd *cobra.Command, args []string) error {
		logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))
		slog.SetDefault(logger)

		baseURL, _ := cmd.Flags().GetString("server")
		client, err := wesclient.NewClient(baseURL)
		if err != nil {
			return fmt.Errorf("create WES client: %w", err)
		}

		slog.Info("Listing workflow runs", "server", baseURL)

		resp, err := client.ListRuns(cmd.Context(), nil)
		if err != nil {
			return fmt.Errorf("list runs: %w", err)
		}
		defer func() { _ = resp.Body.Close() }()

		body, err := io.ReadAll(resp.Body)
		if err != nil {
			return fmt.Errorf("read response: %w", err)
		}
		if resp.StatusCode != http.StatusOK {
			return fmt.Errorf("server returned %s: %s", resp.Status, strings.TrimSpace(string(body)))
		}

		var out generated_wes.RunListResponse
		if err := json.Unmarshal(body, &out); err != nil {
			return fmt.Errorf("decode list response: %w", err)
		}

		if out.Runs == nil || len(*out.Runs) == 0 {
			fmt.Println("No workflow runs found.")
			return nil
		}

		w := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
		if _, err := fmt.Fprintln(w, "RUN ID\tSTATE"); err != nil {
			return err
		}
		for i := range *out.Runs {
			item := (*out.Runs)[i]
			runID, state := describe(item)
			if _, err := fmt.Fprintf(w, "%s\t%s\n", runID, state); err != nil {
				return err
			}
		}
		return w.Flush()
	},
}

// describe extracts a run id and state from a list item, which is a union of
// RunStatus or RunSummary.
func describe(item generated_wes.RunListResponse_Runs_Item) (string, string) {
	if rs, err := item.AsRunStatus(); err == nil {
		state := ""
		if rs.State != nil {
			state = string(*rs.State)
		}
		return rs.RunId, state
	}
	if summary, err := item.AsRunSummary(); err == nil {
		state := ""
		if summary.State != nil {
			state = string(*summary.State)
		}
		return summary.RunId, state
	}
	return "", ""
}
