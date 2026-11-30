package flowcontrol

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type countingRoundTripper struct{ requests atomic.Int64 }

func (t *countingRoundTripper) RoundTrip(*http.Request) (*http.Response, error) {
	t.requests.Add(1)
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"text/plain; version=0.0.4"}},
		Body:       io.NopCloser(strings.NewReader("# TYPE shared_budget gauge\nshared_budget 1\n")),
	}, nil
}

type sharedMetricSignal struct {
	mu      sync.Mutex
	value   float64
	queries int
}

func (s *sharedMetricSignal) Query(context.Context) ([]Sample, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.queries++
	return []Sample{{Value: s.value}}, nil
}

func (s *sharedMetricSignal) set(value float64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.value = value
}

func (s *sharedMetricSignal) queryCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.queries
}

func TestMetricGateCacheOvershootMultipliesAcrossReplicas(t *testing.T) {
	const attemptsPerReplica = 4
	for _, replicas := range []int{1, 2, 3} {
		for _, cacheTTL := range []time.Duration{20 * time.Millisecond, 80 * time.Millisecond} {
			t.Run(fmt.Sprintf("replicas=%d/ttl=%s", replicas, cacheTTL), func(t *testing.T) {
				ctx := context.Background()
				signal := &sharedMetricSignal{value: 1}
				gates := make([]*MetricDispatchGate, 0, replicas)
				for range replicas {
					// Each process has its own cache around the same shared metric signal.
					gates = append(gates, NewMetricDispatchGate(NewCachedMetricSource(signal, cacheTTL), 0.2, 0))
				}

				for i, gate := range gates {
					if got := gate.Budget(ctx); got <= 0 {
						t.Fatalf("replica %d did not prime an open reading: budget=%v", i, got)
					}
				}
				if got := signal.queryCount(); got != replicas {
					t.Fatalf("initial source queries = %d, want %d", got, replicas)
				}

				// The shared signal closes, but each replica can continue admitting from
				// its independently cached open reading until that cache expires.
				signal.set(0)
				admitted := 0
				for _, gate := range gates {
					for range attemptsPerReplica {
						if gate.Budget(ctx) > 0 {
							admitted++
						}
					}
				}
				wantOvershoot := replicas * attemptsPerReplica
				if admitted != wantOvershoot {
					t.Fatalf("cached admissions after source closure = %d, want %d", admitted, wantOvershoot)
				}
				if got := signal.queryCount(); got != replicas {
					t.Fatalf("source queries inside TTL = %d, want %d", got, replicas)
				}

				time.Sleep(cacheTTL + 25*time.Millisecond)
				for i, gate := range gates {
					if got := gate.Budget(ctx); got != 0 {
						t.Fatalf("replica %d budget after cache expiry = %v, want 0", i, got)
					}
				}
				if got := signal.queryCount(); got != 2*replicas {
					t.Fatalf("source queries after expiry = %d, want %d", got, 2*replicas)
				}
			})
		}
	}
}

func TestEndpointScrapeLoadMultipliesPerReplicaAndCacheBoundsIt(t *testing.T) {
	const (
		replicas = 3
		reads    = 5
	)
	for _, tc := range []struct {
		name      string
		cacheTTL  time.Duration
		wantReads int64
	}{
		{name: "uncached", wantReads: replicas * reads},
		{name: "cached", cacheTTL: time.Hour, wantReads: replicas},
	} {
		t.Run(tc.name, func(t *testing.T) {
			transport := &countingRoundTripper{}

			gates := make([]*MetricDispatchGate, 0, replicas)
			for range replicas {
				scraper := NewScrapeMetricSource(ScrapeConfig{
					URL: "http://shared-metrics.invalid", MetricName: "shared_budget", DirectBudget: true,
				})
				scraper.client = &http.Client{Transport: transport}
				var source MetricSource = scraper
				if tc.cacheTTL > 0 {
					source = NewCachedMetricSource(source, tc.cacheTTL)
				}
				gates = append(gates, NewMetricDispatchGate(source, 0.2, 0))
			}

			for _, gate := range gates {
				for range reads {
					if got := gate.Budget(context.Background()); got <= 0 {
						t.Fatalf("budget = %v, want open", got)
					}
				}
			}
			if got := transport.requests.Load(); got != tc.wantReads {
				t.Fatalf("endpoint requests = %d, want %d", got, tc.wantReads)
			}
		})
	}
}
