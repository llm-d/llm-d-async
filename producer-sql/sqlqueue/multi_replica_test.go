package sqlqueue

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestMultiReplicaLifecycle uses independent database pools, as separate
// processor replicas do. It intentionally starts every pool against an empty
// schema at once, then exercises scale-up, graceful scale-down, and crash
// takeover against that shared database.
func TestMultiReplicaLifecycle(t *testing.T) {
	ctx := context.Background()
	dsn := isolatedDSN(t)

	const replicas = 3
	stores := make([]*Store, replicas)
	errs := make([]error, replicas)
	var wg sync.WaitGroup
	for i := range replicas {
		wg.Add(1)
		go func() {
			defer wg.Done()
			stores[i], errs[i] = Open(ctx, dsn, WithMigrate())
		}()
	}
	wg.Wait()
	for i, err := range errs {
		require.NoError(t, err, "replica %d must survive concurrent schema startup", i)
	}
	t.Cleanup(func() {
		for _, store := range stores {
			if store != nil {
				_ = store.Close()
			}
		}
	})

	now := time.Now().Truncate(time.Millisecond)
	consumers := make([]*Consumer, replicas)
	for i := range replicas {
		consumers[i] = NewConsumer(stores[i], "q", fmt.Sprintf("replica-%d", i), leaseTTL, drainTimeout)
	}
	rebalanceGroup(t, consumers, now, 5)
	assertEvenExclusiveOwnership(t, consumers)

	// One request per partition proves the three independent replicas cover the
	// complete queue without overlapping delivery.
	want := enqueueOnePerPartition(t, stores[0], "multi-replica", now)
	var dispatched []string
	for _, consumer := range consumers {
		dispatched = append(dispatched, poll(t, consumer, now)...)
	}
	assert.Equal(t, sorted(want), sorted(dispatched))
	for _, consumer := range consumers {
		for _, id := range consumerIDs(consumer) {
			assert.True(t, ack(t, consumer, id))
		}
	}

	// A graceful departure releases idle partitions immediately. The two live
	// replicas converge on 32 partitions each without waiting for lease expiry.
	consumers[2].Stop()
	rebalance(t, consumers[2], now.Add(10*time.Second))
	rebalanceGroup(t, consumers[:2], now.Add(10*time.Second), 3)
	active, draining := owned(consumers[2])
	assert.Empty(t, active)
	assert.Empty(t, draining)
	for _, consumer := range consumers[:2] {
		active, draining = owned(consumer)
		assert.Len(t, active, Partitions/2)
		assert.Empty(t, draining)
	}

	// Stop heartbeating replica 0 after it has dispatched a request. Replica 1
	// cannot touch that work before the lease TTL, then takes it over, while the
	// old owner's late completion is fenced by the new partition epoch.
	ownedByZero, _ := owned(consumers[0])
	require.NotEmpty(t, ownedByZero)
	crashAt := now.Add(12 * time.Second)
	orphan := idInPartition(t, "crash-takeover", ownedByZero[0])
	require.NoError(t, stores[0].Enqueue(ctx, req(orphan, now.Unix()+3600)))
	require.Equal(t, []string{orphan}, poll(t, consumers[0], crashAt))

	beforeTTL := crashAt.Add(leaseTTL - time.Second)
	rebalance(t, consumers[1], beforeTTL)
	assert.Empty(t, poll(t, consumers[1], beforeTTL), "a live lease prevents early takeover")

	afterTTL := crashAt.Add(leaseTTL + time.Second)
	rebalance(t, consumers[1], afterTTL)
	active, _ = owned(consumers[1])
	assert.Len(t, active, Partitions)
	assert.Equal(t, []string{orphan}, poll(t, consumers[1], afterTTL))
	assert.False(t, ack(t, consumers[0], orphan), "the crashed replica's late result is fenced")
	assert.True(t, ack(t, consumers[1], orphan))
}

func rebalanceGroup(t *testing.T, consumers []*Consumer, now time.Time, rounds int) {
	t.Helper()
	for round := range rounds {
		for _, consumer := range consumers {
			rebalance(t, consumer, now.Add(time.Duration(round)*time.Second))
		}
	}
}

func assertEvenExclusiveOwnership(t *testing.T, consumers []*Consumer) {
	t.Helper()
	seen := make(map[int]string, Partitions)
	for _, consumer := range consumers {
		active, draining := owned(consumer)
		assert.Empty(t, draining)
		// Rebalances are decentralized; during convergence one replica may sit
		// one partition below floor while peers hold the two remainders.
		assert.GreaterOrEqual(t, len(active), Partitions/len(consumers)-1)
		assert.LessOrEqual(t, len(active), (Partitions+len(consumers)-1)/len(consumers))
		for _, partition := range active {
			previous, duplicate := seen[partition]
			assert.False(t, duplicate, "partition %d owned by %s and %s", partition, previous, consumer.owner)
			seen[partition] = consumer.owner
		}
	}
	assert.Len(t, seen, Partitions)
}

func consumerIDs(consumer *Consumer) []string {
	consumer.mu.Lock()
	defer consumer.mu.Unlock()
	ids := make([]string, 0, len(consumer.inflight))
	for key := range consumer.inflight {
		ids = append(ids, key.ID)
	}
	sort.Strings(ids)
	return ids
}
