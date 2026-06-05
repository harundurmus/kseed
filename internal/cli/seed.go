package cli

import (
	"context"
	"fmt"
	"os"
	"os/signal"

	"github.com/harundurmus/kseed/internal/config"
	"github.com/harundurmus/kseed/internal/runner"
	"github.com/harundurmus/kseed/internal/sink/kafka"
	"github.com/spf13/cobra"
)

func SeedCommand() *cobra.Command {
	var seed uint64
	cmd := &cobra.Command{
		Use:   "seed <file>",
		Short: "Generate fake data from seed.yaml and produce it to Kafka",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := config.Load(args[0])
			if err != nil {
				return err
			}
			s, err := kafka.New(cfg.Broker.Brokers)
			if err != nil {
				return err
			}
			defer s.Close()

			ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
			defer stop()

			r := runner.New(s, nil, seed)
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
				return fmt.Errorf("one or more topics failed")
			}
			return nil
		},
	}
	cmd.Flags().Uint64Var(&seed, "seed", 1, "deterministic generation seed")
	return cmd
}
