package runner

import (
	"context"
	"sync"

	"github.com/harundurmus/kseed/internal/config"
)

// RunAll runs every topic in its own goroutine and returns one Result each
// (order matches the input topics). A topic error is recorded in its Result
// rather than aborting the others.
func (r *Runner) RunAll(ctx context.Context, topics []config.Topic) []Result {
	results := make([]Result, len(topics))
	var wg sync.WaitGroup
	for i, t := range topics {
		wg.Add(1)
		go func(i int, t config.Topic) {
			defer wg.Done()
			res, err := r.RunTopic(ctx, t)
			if err != nil {
				res.Errors++
				res.lastErr = err
			}
			results[i] = res
		}(i, t)
	}
	wg.Wait()
	return results
}
