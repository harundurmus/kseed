package cli

import (
	"fmt"
	"os"

	"github.com/spf13/cobra"
)

const scaffold = `broker:
  brokers: ["localhost:9092"]
# registry:
#   url: "http://localhost:8081"   # required only for avro/protobuf
topics:
  - name: orders
    format: json                   # json | json-schema | avro | protobuf
    schema: ./schemas/order.json
    create: true
    partitions: 3
    count: 1000                     # 0 = infinite stream
    rate: "50/s"                    # empty = unthrottled
    key: "{{ .customerId }}"
    fields:
      status:   { oneof: ["NEW", "PAID", "SHIPPED"] }
      amount:   { faker: price, min: 10, max: 5000 }
      currency: { const: "TRY" }
`

func writeScaffold(path string) error {
	if _, err := os.Stat(path); err == nil {
		return fmt.Errorf("%s already exists; refusing to overwrite", path)
	}
	return os.WriteFile(path, []byte(scaffold), 0o644)
}

func InitCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "init [file]",
		Short: "Write a starter seed.yaml",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			path := "seed.yaml"
			if len(args) == 1 {
				path = args[0]
			}
			if err := writeScaffold(path); err != nil {
				return err
			}
			fmt.Printf("✓ wrote %s\n", path)
			return nil
		},
	}
}
