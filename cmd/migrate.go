package cmd

import (
	"github.com/spf13/cobra"

	"alertengine/platform/sqlite"
)

func migrateCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "migrate",
		Short: "Apply pending database migrations and exit",
		Args:  cobra.NoArgs,
		RunE: func(*cobra.Command, []string) error {
			db, err := sqlite.Open(env("DATABASE_PATH", defaultDatabase))
			if err != nil {
				return err
			}
			return db.Close()
		},
	}
}
