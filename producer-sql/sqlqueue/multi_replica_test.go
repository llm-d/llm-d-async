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

	const (
		replicas       = 3
		handoffTimeout = 30 * time.Second
	)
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
		consumers[i] = NewConsumer(stores[i], "q", fmt.Sprintf("replica-%d", i), leaseTTL, handoffTimeout)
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
	for _, consumer := range consumers[:2] {
		for _, id := range consumerIDs(consumer) {
			assert.True(t, ack(t, consumer, id))
		}
	}

	// A graceful departure releases idle partitions immediately but keeps busy
	// partitions draining until the handoff timeout. Keep all of replica 2's
	// work in flight to prove survivors cannot take it early, then must redeliver
	// it after the bounded handoff and fence the old owner's late completions.
	departingIDs := consumerIDs(consumers[2])
	require.NotEmpty(t, departingIDs)
	departingPartitions, departingDraining := owned(consumers[2])
	assert.Empty(t, departingDraining)
	require.Len(t, departingIDs, len(departingPartitions))

	stopAt := now.Add(10 * time.Second)
	consumers[2].Stop()
	rebalance(t, consumers[2], stopAt)
	rebalanceGroup(t, consumers[:2], stopAt, 3)
	active, draining := owned(consumers[2])
	assert.Empty(t, active)
	require.Equal(t, departingPartitions, draining)
	assert.Empty(t, poll(t, consumers[0], stopAt.Add(2*time.Second)))
	assert.Empty(t, poll(t, consumers[1], stopAt.Add(2*time.Second)))

	handoffAt := stopAt.Add(handoffTimeout)
	for at := stopAt.Add(10 * time.Second); at.Before(handoffAt); at = at.Add(10 * time.Second) {
		rebalance(t, consumers[2], at)
		for _, consumer := range consumers[:2] {
			rebalance(t, consumer, at)
		}
		_, draining = owned(consumers[2])
		require.Equal(t, departingPartitions, draining, "busy partitions must not move before handoff timeout")
	}
	beforeHandoff := handoffAt.Add(-time.Second)
	rebalance(t, consumers[2], beforeHandoff)
	for _, consumer := range consumers[:2] {
		rebalance(t, consumer, beforeHandoff)
	}
	_, draining = owned(consumers[2])
	require.Equal(t, departingPartitions, draining, "busy partitions must remain until handoff timeout")
	survivorPartitions := make(map[int]struct{}, Partitions-len(departingPartitions))
	for _, consumer := range consumers[:2] {
		active, _ = owned(consumer)
		for _, partition := range active {
			assert.NotContains(t, departingPartitions, partition, "survivor took draining partition before handoff timeout")
			survivorPartitions[partition] = struct{}{}
		}
	}
	assert.Len(t, survivorPartitions, Partitions-len(departingPartitions))

	afterHandoff := handoffAt.Add(time.Second)
	rebalance(t, consumers[2], afterHandoff)
	rebalanceGroup(t, consumers[:2], afterHandoff, 3)
	_, draining = owned(consumers[2])
	assert.Empty(t, draining)
	assertEvenExclusiveOwnership(t, consumers[:2])
	var redelivered []string
	for _, consumer := range consumers[:2] {
		redelivered = append(redelivered, poll(t, consumer, afterHandoff.Add(2*time.Second))...)
	}
	assert.Equal(t, departingIDs, sorted(redelivered))
	for _, id := range departingIDs {
		assert.False(t, ack(t, consumers[2], id), "the departed replica's late result is fenced")
	}
	for _, consumer := range consumers[:2] {
		for _, id := range consumerIDs(consumer) {
			assert.True(t, ack(t, consumer, id))
		}
	}

	// Stop heartbeating replica 0 after it has dispatched a request. Replica 1
	// cannot touch that work before the lease TTL, then takes it over, while the
	// old owner's late completion is fenced by the new partition epoch.
	ownedByZero, _ := owned(consumers[0])
	require.NotEmpty(t, ownedByZero)
	crashAt := afterHandoff.Add(5 * time.Second)
	rebalance(t, consumers[0], crashAt)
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
