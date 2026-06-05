package cli

import (
	"context"
	"fmt"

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

			r := runner.New(s, nil, seed)
			ctx := context.Background()
			for _, t := range cfg.Topics {
				res, err := r.RunTopic(ctx, t)
				if err != nil {
					return err
				}
				fmt.Printf("✓ %s: %d/%d produced\n", res.Topic, res.Produced, t.Count)
			}
			return nil
		},
	}
	cmd.Flags().Uint64Var(&seed, "seed", 1, "deterministic generation seed")
	return cmd
}
