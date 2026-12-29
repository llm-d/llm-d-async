/*
Copyright 2026 The llm-d Authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package flowcontrol

import (
	"context"
	"fmt"
	"time"
)

// CachedMetricSource wraps a MetricSource with a TTL cache so that repeated
// queries within the TTL return the cached result instead of hitting the
// backend (e.g. Prometheus) on every call.
type CachedMetricSource struct {
	source MetricSource
	ttl    time.Duration
	now    func() time.Time

	queryLock chan struct{}

	samples []Sample
	err     error
	expiry  time.Time
}

// NewCachedMetricSource wraps the given source with a cache that holds results
// for the specified TTL duration.
func NewCachedMetricSource(source MetricSource, ttl time.Duration) *CachedMetricSource {
	return &CachedMetricSource{
		source:    source,
		ttl:       ttl,
		now:       time.Now,
		queryLock: make(chan struct{}, 1),
	}
}

// Query returns cached samples if the cache is still valid, otherwise
// delegates to the underlying source and caches the result. Waiting for an
// in-flight query honors the caller's context.
//
// A refresh that fails after the caller's own context ended is not cached:
// that error describes the caller (a gate-wait deadline, a shutdown), not
// the backend, and caching it would hand every other gate the fallback
// budget until the TTL runs out.
func (c *CachedMetricSource) Query(ctx context.Context) ([]Sample, error) {
	select {
	case c.queryLock <- struct{}{}:
		defer func() { <-c.queryLock }()
	case <-ctx.Done():
		return nil, fmt.Errorf("waiting for metric refresh: %w", ctx.Err())
	}

	now := c.now()
	if now.Before(c.expiry) {
		return c.samples, c.err
	}

	samples, err := c.source.Query(ctx)
	if err != nil && ctx.Err() != nil {
		return nil, fmt.Errorf("metric source query: %w", err)
	}
	c.samples, c.err = samples, err
	c.expiry = now.Add(c.ttl)
	if err != nil {
		// A query that timed out may have taken longer than the TTL. Counted from
		// its start, its error would expire at once, and every caller would wait
		// for a timeout of its own.
		c.expiry = c.now().Add(c.ttl)
	}
	return c.samples, c.err
}
