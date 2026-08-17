package submit

import (
	"log/slog"
	"os"

	"github.com/spf13/cobra"
)

var Cmd = &cobra.Command{
	Use:     "submit",
	Aliases: []string{"submit"},
	Short:   "Submit a workflow request",
	Run: func(cmd *cobra.Command, args []string) {
		logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))
		slog.SetDefault(logger)

		slog.Info("Submitting workflow")

	},
}
