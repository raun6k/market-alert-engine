// Package cmd holds the run modes of the engine.
package cmd

import (
	"fmt"
	"os"

	"github.com/spf13/cobra"
)

// Execute runs the chosen command and returns the exit code.
func Execute() int {
	root := &cobra.Command{
		Use:           "alertengine",
		Short:         "Watches market data and alerts each trader exactly once",
		SilenceUsage:  true,
		SilenceErrors: true,
	}
	root.AddCommand(serveCommand(), migrateCommand())
	if err := root.Execute(); err != nil {
		fmt.Fprintln(os.Stderr, "alertengine:", err)
		return 1
	}
	return 0
}
