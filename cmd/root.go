package cmd

import (
	"os"
	"strings"

	"github.com/calypr/turbine/cmd/list"
	"github.com/calypr/turbine/cmd/server"
	"github.com/calypr/turbine/cmd/submit"
	"github.com/spf13/cobra"
)

var serverBaseURL string

// RootCmd represents the root command
var RootCmd = &cobra.Command{
	Use:           "turbine",
	Aliases:       []string{"wes-servr"},
	SilenceErrors: true,
	SilenceUsage:  true,
	PersistentPreRun: func(cmd *cobra.Command, args []string) {
		//pre-run code here
	},
}

func init() {
	defaultServerURL := strings.TrimSpace(os.Getenv("WES_SERVER_URL"))
	if defaultServerURL == "" {
		defaultServerURL = strings.TrimSpace(os.Getenv("WES_SERVER_URL"))
	}
	if defaultServerURL == "" {
		defaultServerURL = "http://127.0.0.1:8080"
	}
	RootCmd.PersistentFlags().StringVar(&serverBaseURL, "server", defaultServerURL, "Turbine server base URL")
	RootCmd.AddCommand(server.Cmd)
	RootCmd.AddCommand(submit.Cmd)
	RootCmd.AddCommand(list.Cmd)
}
