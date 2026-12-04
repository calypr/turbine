package engines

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
	Use:     "engines",
	Aliases: []string{"engines"},
	Short:   "List workflow engines",
	RunE: func(cmd *cobra.Command, args []string) error {
		logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))
		slog.SetDefault(logger)

		baseURL, _ := cmd.Flags().GetString("server")
		client, err := wesclient.NewClient(baseURL)
		if err != nil {
			return fmt.Errorf("create WES client: %w", err)
		}

		slog.Info("Getting service info", "server", baseURL)

		resp, err := client.GetServiceInfo(cmd.Context())
		if err != nil {
			return fmt.Errorf("get service info: %w", err)
		}
		defer func() { _ = resp.Body.Close() }()

		body, err := io.ReadAll(resp.Body)
		if err != nil {
			return fmt.Errorf("read response: %w", err)
		}
		if resp.StatusCode != http.StatusOK {
			return fmt.Errorf("server returned %s: %s", resp.Status, strings.TrimSpace(string(body)))
		}

		var out generated_wes.ServiceInfo
		if err := json.Unmarshal(body, &out); err != nil {
			return fmt.Errorf("decode service info response: %w", err)
		}

		fmt.Println("Workflow Engine Versions:")
		for k, v := range out.WorkflowEngineVersions {
			if v.WorkflowEngineVersion != nil {
				for _, version := range *v.WorkflowEngineVersion {
					fmt.Printf("  %s: %s\n", k, version)
				}
			}
		}
		return nil
	},
}
