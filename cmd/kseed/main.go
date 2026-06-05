package main

import (
	"fmt"
	"os"

	"github.com/harundurmus/kseed/internal/cli"
	"github.com/spf13/cobra"
)

func main() {
	root := &cobra.Command{
		Use:   "kseed",
		Short: "Schema-aware fake data seeder for Kafka",
	}
	root.AddCommand(cli.SeedCommand())
	root.AddCommand(cli.ValidateCommand())
	if err := root.Execute(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
