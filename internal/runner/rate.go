package runner

import (
	"fmt"
	"strconv"
	"strings"

	"golang.org/x/time/rate"
)

// parseRate parses "<n>/s|m|h" into a limiter. Empty spec returns (nil, nil)
// meaning unthrottled.
func parseRate(spec string) (*rate.Limiter, error) {
	if spec == "" {
		return nil, nil
	}
	parts := strings.SplitN(spec, "/", 2)
	if len(parts) != 2 {
		return nil, fmt.Errorf("rate %q: expected \"<n>/s|m|h\"", spec)
	}
	n, err := strconv.Atoi(strings.TrimSpace(parts[0]))
	if err != nil || n <= 0 {
		return nil, fmt.Errorf("rate %q: numerator must be a positive integer", spec)
	}
	var perSec float64
	switch strings.TrimSpace(parts[1]) {
	case "s":
		perSec = float64(n)
	case "m":
		perSec = float64(n) / 60
	case "h":
		perSec = float64(n) / 3600
	default:
		return nil, fmt.Errorf("rate %q: unit must be s, m, or h", spec)
	}
	return rate.NewLimiter(rate.Limit(perSec), 1), nil
}
