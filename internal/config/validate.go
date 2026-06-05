package config

import "fmt"

var knownFormats = map[string]bool{
	"json": true, "json-schema": true, "avro": true, "protobuf": true,
}

// Validate returns all configuration errors at once (not just the first), so a
// user fixes everything in one pass. It does not touch the network.
func (c *Config) Validate() []error {
	var errs []error
	if len(c.Broker.Brokers) == 0 {
		errs = append(errs, fmt.Errorf("broker.brokers: at least one broker address is required"))
	}
	if len(c.Topics) == 0 {
		errs = append(errs, fmt.Errorf("topics: at least one topic is required"))
	}
	for i, t := range c.Topics {
		prefix := fmt.Sprintf("topics[%d]", i)
		if t.Name == "" {
			errs = append(errs, fmt.Errorf("%s.name: required", prefix))
		}
		if !knownFormats[t.Format] {
			errs = append(errs, fmt.Errorf("%s.format: %q is not a known format (json, json-schema, avro, protobuf)", prefix, t.Format))
		}
		if t.Schema == "" {
			errs = append(errs, fmt.Errorf("%s.schema: schema file path is required", prefix))
		}
		if (t.Format == "avro" || t.Format == "protobuf") && c.Registry.URL == "" {
			errs = append(errs, fmt.Errorf("%s: format %q requires registry.url to be set", prefix, t.Format))
		}
		if t.Count < 0 {
			errs = append(errs, fmt.Errorf("%s.count: must be >= 0 (0 means infinite)", prefix))
		}
	}
	return errs
}
