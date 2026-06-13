package cli

import (
	"context"
	"fmt"
	"os"
	"os/signal"

	"github.com/harundurmus/kseed/internal/config"
	"github.com/harundurmus/kseed/internal/registry"
	"github.com/harundurmus/kseed/internal/runner"
	"github.com/harundurmus/kseed/internal/sink/kafka"
	"github.com/spf13/cobra"
)

func SeedCommand() *cobra.Command {
	var seed uint64
	var dryRun bool
	var maxErrors int
	cmd := &cobra.Command{
		Use:   "seed <file>",
		Short: "Generate fake data from seed.yaml and produce it to Kafka",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := config.Load(args[0])
			if err != nil {
				return err
			}
			if problems := cfg.Validate(); len(problems) > 0 {
				for _, p := range problems {
					fmt.Fprintf(os.Stderr, "✗ %s\n", p)
				}
				return fmt.Errorf("%d config problem(s) found; fix them or run 'kseed validate'", len(problems))
			}
			s, err := kafka.New(cfg.Broker.Brokers, cfg.Broker.TLS, cfg.Broker.SASL)
			if err != nil {
				return err
			}
			defer s.Close()

			ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
			defer stop()

			var reg runner.Registry
			if cfg.Registry.URL != "" {
				rc, err := registry.New(cfg.Registry.URL, cfg.Registry.TLS, cfg.Registry.Auth)
				if err != nil {
					return err
				}
				reg = rc
			}
			r := runner.New(s, reg, seed).WithDryRun(dryRun).WithMaxErrors(maxErrors)
			results := r.RunAll(ctx, cfg.Topics)

			failed := false
			for i, res := range results {
				if res.Err() != nil {
					failed = true
					fmt.Fprintf(os.Stderr, "✗ %s: %v\n", res.Topic, res.Err())
					continue
				}
				fmt.Printf("✓ %s: %d/%d produced\n", res.Topic, res.Produced, cfg.Topics[i].Count)
			}
			if failed {
				return &exitError{code: 2, msg: "one or more topics failed"}
			}
			return nil
		},
	}
	cmd.Flags().Uint64Var(&seed, "seed", 1, "deterministic generation seed")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "print generated messages instead of producing")
	cmd.Flags().IntVar(&maxErrors, "max-errors", 0, "max per-message errors tolerated before aborting a topic")
	return cmd
}
