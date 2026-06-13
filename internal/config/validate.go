package config

import "fmt"

var knownFormats = map[string]bool{
	"json": true, "json-schema": true, "avro": true, "protobuf": true,
}

var saslMechanisms = map[string]bool{
	"plain": true, "scram-sha-256": true, "scram-sha-512": true,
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
	if s := c.Broker.SASL; s != nil {
		if !saslMechanisms[s.Mechanism] {
			errs = append(errs, fmt.Errorf("broker.sasl.mechanism: %q is not supported (plain, scram-sha-256, scram-sha-512)", s.Mechanism))
		}
		if s.Username == "" || s.Password == "" {
			errs = append(errs, fmt.Errorf("broker.sasl: username and password are both required"))
		}
	}
	if t := c.Broker.TLS; t != nil {
		if (t.CertFile == "") != (t.KeyFile == "") {
			errs = append(errs, fmt.Errorf("broker.tls: certFile and keyFile must be set together"))
		}
	}
	if t := c.Registry.TLS; t != nil {
		if (t.CertFile == "") != (t.KeyFile == "") {
			errs = append(errs, fmt.Errorf("registry.tls: certFile and keyFile must be set together"))
		}
	}
	if a := c.Registry.Auth; a != nil {
		hasBasic := a.Username != "" || a.Password != ""
		if hasBasic && a.Token != "" {
			errs = append(errs, fmt.Errorf("registry.auth: use either username/password or token, not both"))
		}
		if (a.Username == "") != (a.Password == "") {
			errs = append(errs, fmt.Errorf("registry.auth: username and password must be set together"))
		}
	}
	return errs
}
