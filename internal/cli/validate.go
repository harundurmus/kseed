package cli

import (
	"fmt"
	"os"

	"github.com/harundurmus/kseed/internal/config"
	"github.com/harundurmus/kseed/internal/schema"
	"github.com/spf13/cobra"

	_ "github.com/harundurmus/kseed/internal/parsers/avro"
	_ "github.com/harundurmus/kseed/internal/parsers/jsonsample"
	_ "github.com/harundurmus/kseed/internal/parsers/jsonschema"
	_ "github.com/harundurmus/kseed/internal/parsers/protobuf"
)

func ValidateCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "validate <file>",
		Short: "Validate seed.yaml and schemas without producing to the broker",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := config.Load(args[0])
			if err != nil {
				return err
			}
			var problems []error
			problems = append(problems, cfg.Validate()...)

			for i, t := range cfg.Topics {
				if t.Schema != "" {
					raw, err := os.ReadFile(t.Schema)
					if err != nil {
						problems = append(problems, fmt.Errorf("topics[%d].schema: %v", i, err))
					} else if p, ok := schema.ParserFor(t.Format); ok {
						if _, err := p.Parse(raw); err != nil {
							problems = append(problems, fmt.Errorf("topics[%d] schema parse: %v", i, err))
						}
					}
				}
			}

			if len(problems) > 0 {
				for _, p := range problems {
					fmt.Fprintf(os.Stderr, "✗ %s\n", p)
				}
				return fmt.Errorf("%d problem(s) found", len(problems))
			}
			fmt.Println("✓ config valid")
			return nil
		},
	}
}
