package flowcontrol

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestQuotaPrecheckCache_InvalidationPruning(t *testing.T) {
	t.Run("empty refresh prunes all prior invalidations", func(t *testing.T) {
		cache := NewQuotaPrecheckCache()
		for i := range 5000 {
			cache.Invalidate("backend-a", string(rune('a'+(i%26)))+":"+time.Duration(i).String())
		}
		require.NoError(t, cache.Refresh(context.Background(), nil))
		remaining := 0
		cache.invalidated.Range(func(_, _ any) bool {
			remaining++
			return true
		})
		assert.Zero(t, remaining, "empty refresh must prune all invalidation entries")
	})

	t.Run("snapshot genuinely records stale full usage while invalidation keeps budget open", func(t *testing.T) {
		store := &staleABAFake{slotUsed: map[string]int64{"q:team_id:aba": 1}}
		entered := make(chan struct{})
		proceed := make(chan struct{})
		store.onCaptured = func() {
			close(entered)
			<-proceed
		}
		gate := NewQuotaGate(store, "team_id", QuotaModeConcurrency, 1, 0, "q:").WithAttributeValue("aba")
		cache := NewQuotaPrecheckCache()
		gate.BindPrecheck(cache)

		done := make(chan error, 1)
		go func() {
			done <- cache.Refresh(context.Background(), []*QuotaGate{gate})
		}()
		<-entered

		// Simulate local slot release while the stale full=1 read is still in flight.
		store.slotUsed["q:team_id:aba"] = 0
		bk, ok := gate.BackendKey()
		require.True(t, ok)
		cache.Invalidate(bk, "q:team_id:aba")
		close(proceed)
		require.NoError(t, <-done)

		raw, loaded := cache.backends.Load(bk)
		require.True(t, loaded)
		snap := raw.(*backendState).snap.Load()
		require.NotNil(t, snap)
		assert.Equal(t, int64(1), snap.usage[backendUsageKey{mode: QuotaModeConcurrency, key: "q:team_id:aba"}],
			"stale snapshot must genuinely carry captured usage=1")
		assert.Equal(t, 1.0, gate.Budget(context.Background()),
			"epoch invalidation must override the stale snapshot and keep budget open")

		// A fresh refresh started after release sees 1 again and closes budget.
		store.onCaptured = nil
		store.slotUsed["q:team_id:aba"] = 1
		require.NoError(t, cache.Refresh(context.Background(), []*QuotaGate{gate}))
		assert.Equal(t, 0.0, gate.Budget(context.Background()))
	})
}

type staleABAFake struct {
	slotUsed   map[string]int64
	onCaptured func()
}

func (f *staleABAFake) AcquireSlot(context.Context, string, int) (func(), bool, error) {
	return nil, true, nil
}
func (f *staleABAFake) Admit(context.Context, string, int, time.Duration) (bool, error) {
	return true, nil
}
func (f *staleABAFake) CheckUsageBatch(_ context.Context, slotKeys, _ []string, _ []time.Duration) ([]int64, []int64, error) {
	// Capture counts BEFORE blocking so release() cannot mutate what we return.
	captured := make([]int64, len(slotKeys))
	for i, k := range slotKeys {
		captured[i] = f.slotUsed[k]
	}
	if f.onCaptured != nil {
		f.onCaptured()
	}
	return captured, nil, nil
}
