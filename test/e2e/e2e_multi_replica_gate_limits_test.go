package e2e

import (
	"context"
	"fmt"
	"math"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	goredis "github.com/redis/go-redis/v9"

	"github.com/llm-d/llm-d-async/api"
)

const (
	multiGateDeployment = "multi-replica-gates-llm-d-async"
	multiGateInstance   = "multi-replica-gates"

	leasedRateQueue   = "multi-gate-leased-rate"
	leasedRateResults = "multi-gate-leased-rate-results"
	leasedRateControl = "e2e:multi:leased-rate:control"
	leasedRateState   = "e2e:multi:leased-rate:state"

	quotaConcurrencyQueue   = "multi-gate-quota-concurrency"
	quotaConcurrencyResults = "multi-gate-quota-concurrency-results"
	quotaConcurrencyKey     = "e2e:multi:concurrency:tenant:shared"

	quotaRateQueue   = "multi-gate-quota-rate"
	quotaRateResults = "multi-gate-quota-rate-results"
	quotaRateKey     = "e2e:multi:rate:tenant:shared"

	localConcurrencyQueue   = "multi-gate-local-concurrency"
	localConcurrencyResults = "multi-gate-local-concurrency-results"
)

var _ = ginkgo.Describe("Multi-replica gate limits E2E", ginkgo.Ordered, func() {
	var ctx context.Context

	ginkgo.BeforeAll(func() {
		ctx = context.Background()
		scaleAsyncDeployment(multiGateDeployment, 3)
	})

	ginkgo.BeforeEach(func() {
		ctx = context.Background()
		setSimulatorLatency(0)
		clearMultiGateState(ctx)
		scaleAsyncDeployment(multiGateDeployment, 3)
	})

	ginkgo.AfterEach(func() {
		setSimulatorLatency(0)
		clearMultiGateState(ctx)
	})

	ginkgo.AfterAll(func() {
		scaleAsyncDeployment(multiGateDeployment, 1)
	})

	ginkgo.It("applies one leased dispatch rate across all replicas", func() {
		const requests = 6
		writeLeasedRateCommand(ctx, 0, 30*time.Second, "paused")
		enqueueTrackedTenantBatch(ctx, leasedRateQueue, "multi-leased-", requests)

		gomega.Consistently(func() int64 {
			return getResultCount(ctx, rdb, leasedRateResults)
		}, 2*time.Second, 200*time.Millisecond).Should(gomega.Equal(int64(0)),
			"a zero rate must pause every replica")

		writeLeasedRateCommand(ctx, 2, 30*time.Second, "open")
		started := time.Now()
		gomega.Eventually(func() int64 {
			return getResultCount(ctx, rdb, leasedRateResults)
		}, 15*time.Second, 100*time.Millisecond).Should(gomega.Equal(int64(requests)))
		gomega.Expect(time.Since(started)).To(gomega.BeNumerically(">=", 2*time.Second),
			"six admissions at two RPS with a one-token burst cannot complete immediately")
		assertExactResultsFromQueue(ctx, leasedRateResults, "multi-leased-", requests, 5*time.Second)
		assertSimulatorDispatchesExactlyOnce("multi-leased-", requests)
	})

	ginkgo.It("keeps a concurrency quota deployment-wide across replica counts", func() {
		setSimulatorLatency(3 * time.Second)
		for _, replicas := range []int{3, 2} {
			ginkgo.By(fmt.Sprintf("actively exercising the shared quota with %d ready replicas", replicas))
			scaleAsyncDeployment(multiGateDeployment, replicas)
			clearQueueState(ctx, quotaConcurrencyQueue, quotaConcurrencyResults)
			gomega.Expect(rdb.Del(ctx, quotaConcurrencyKey).Err()).To(gomega.Succeed())

			const requests = 8
			prefix := fmt.Sprintf("multi-quota-concurrency-%d-", replicas)
			enqueueTrackedTenantBatch(ctx, quotaConcurrencyQueue, prefix, requests)
			gomega.Eventually(func() int64 {
				return quotaCounter(ctx, quotaConcurrencyKey)
			}, 15*time.Second, 100*time.Millisecond).Should(gomega.Equal(int64(2)),
				"the shared Redis quota counter must reach its limit")
			gomega.Consistently(func() int64 {
				return quotaCounter(ctx, quotaConcurrencyKey)
			}, 3*time.Second, 100*time.Millisecond).Should(gomega.BeNumerically("<=", 2),
				"the shared Redis quota counter must never exceed its deployment-wide limit")
			assertExactResultsFromQueue(ctx, quotaConcurrencyResults, prefix, requests, 30*time.Second)
			assertSimulatorDispatchesExactlyOnce(prefix, requests)
		}
	})

	ginkgo.It("keeps a rate quota deployment-wide", func() {
		const requests = 8
		enqueueTrackedTenantBatch(ctx, quotaRateQueue, "multi-quota-rate-", requests)

		gomega.Eventually(func() int64 {
			return getResultCount(ctx, rdb, quotaRateResults)
		}, 10*time.Second, 100*time.Millisecond).Should(gomega.Equal(int64(4)))
		gomega.Consistently(func() int64 {
			return getResultCount(ctx, rdb, quotaRateResults)
		}, 2*time.Second, 100*time.Millisecond).Should(gomega.Equal(int64(4)),
			"the first four admissions must consume the shared four-second window")

		assertExactResultsFromQueue(ctx, quotaRateResults, "multi-quota-rate-", requests, 15*time.Second)
		assertSimulatorDispatchesExactlyOnce("multi-quota-rate-", requests)
	})

	ginkgo.It("multiplies local concurrency by the ready replica count", func() {
		setSimulatorLatency(3 * time.Second)
		for _, replicas := range []int{2, 3} {
			ginkgo.By(fmt.Sprintf("checking %d ready replicas", replicas))
			scaleAsyncDeployment(multiGateDeployment, replicas)
			clearQueueState(ctx, localConcurrencyQueue, localConcurrencyResults)
			prefix := fmt.Sprintf("multi-local-%d-", replicas)
			requests := replicas * 4
			enqueueTrackedTenantBatch(ctx, localConcurrencyQueue, prefix, requests)
			assertAggregateInflight(localConcurrencyQueue, replicas*2)
			assertAggregateInflightNeverExceeds(localConcurrencyQueue, replicas*2, 3*time.Second)
			assertExactResultsFromQueue(ctx, localConcurrencyResults, prefix, requests, 30*time.Second)
			assertSimulatorDispatchesExactlyOnce(prefix, requests)
		}
	})

	ginkgo.It("uses one Redis budget signal on every replica without treating it as an absolute limit", func() {
		setSimulatorLatency(3 * time.Second)
		clearMultiReplicaState(ctx)
		scaleAsyncDeployment(multiReplicaDeployment, 3)
		ginkgo.DeferCleanup(func() {
			setSimulatorLatency(0)
			scaleAsyncDeployment(multiReplicaDeployment, 1)
			clearMultiReplicaState(ctx)
		})

		pods := asyncPodNames(multiReplicaInstance)
		gomega.Expect(pods).To(gomega.HaveLen(3))
		gomega.Expect(rdb.Set(ctx, multiReplicaBudgetKey, "0", 0).Err()).To(gomega.Succeed())
		const requests = 12
		for i := range requests {
			enqueueMessage(ctx, rdb, multiReplicaRequestQueue,
				makeTrackedRequestMessage(fmt.Sprintf("multi-budget-%02d", i), 5*time.Minute))
		}
		backlogByPod := waitForMetricOnPods(pods, "llm_d_async_async_broker_backlog", multiReplicaRequestQueue, requests)
		availabilityByPod := waitForMetricOnPods(pods, "llm_d_async_async_broker_backlog_source_available", multiReplicaRequestQueue, 1)
		gomega.Expect(metricSum(backlogByPod)).To(gomega.Equal(float64(len(pods)*requests)),
			"summing independently polled shared backlog must demonstrate replica multiplication")
		gomega.Expect(availabilityByPod).To(gomega.HaveLen(len(pods)),
			"every current pod must report a successful backlog read")
		gomega.Expect(deduplicatedBacklogForPods(pods, multiReplicaRequestQueue)).To(
			gomega.HaveKeyWithValue(multiReplicaRequestQueue, float64(requests)),
			"the documented PromQL must filter unavailable sources and deduplicate replica observations")
		gomega.Consistently(func() int64 {
			return getResultCount(ctx, rdb, multiReplicaResultQueue)
		}, 2*time.Second, 200*time.Millisecond).Should(gomega.Equal(int64(0)))

		gomega.Expect(rdb.Set(ctx, multiReplicaBudgetKey, "1", 0).Err()).To(gomega.Succeed())
		assertPodsInflightForQueue(pods, multiReplicaRequestQueue, multiReplicaWorkers)
		assertExactTerminalResults(ctx, "multi-budget-", requests, 30*time.Second)
		assertSimulatorDispatchesExactlyOnce("multi-budget-", requests)
	})
})

func clearMultiGateState(ctx context.Context) {
	for _, queues := range [][2]string{
		{leasedRateQueue, leasedRateResults},
		{quotaConcurrencyQueue, quotaConcurrencyResults},
		{quotaRateQueue, quotaRateResults},
		{localConcurrencyQueue, localConcurrencyResults},
	} {
		clearQueueState(ctx, queues[0], queues[1])
	}
	rdb.Del(ctx, leasedRateControl, leasedRateState, quotaConcurrencyKey, quotaRateKey) //nolint:errcheck
}

func writeLeasedRateCommand(ctx context.Context, rate float64, validity time.Duration, decision string) {
	now, err := rdb.Time(ctx).Result()
	gomega.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred())
	validUntil := now.Add(validity).UnixMilli()
	gomega.ExpectWithOffset(1, rdb.HSet(ctx, leasedRateControl, map[string]any{
		"api_version":         api.DispatchRateLimitAPIVersion,
		"pool_id":             "leased-rate",
		"max_admission_rps":   rate,
		"valid_until_unix_ms": validUntil,
		"decision_id":         decision,
	}).Err()).To(gomega.Succeed())
	gomega.ExpectWithOffset(1, rdb.PExpireAt(ctx, leasedRateControl, time.UnixMilli(validUntil)).Err()).To(gomega.Succeed())
}

func enqueueTrackedTenantBatch(ctx context.Context, queue, prefix string, count int) {
	for i := range count {
		msg := makeTrackedRequestMessage(fmt.Sprintf("%s%02d", prefix, i), 5*time.Minute)
		msg.Metadata = map[string]string{"tenant": "shared"}
		enqueueMessage(ctx, rdb, queue, msg)
	}
}

func quotaCounter(ctx context.Context, key string) int64 {
	value, err := rdb.Get(ctx, key).Int64()
	if err == goredis.Nil {
		return 0
	}
	gomega.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred())
	return value
}

func aggregateInflightForPods(pods []string, queue string) float64 {
	query := fmt.Sprintf(`sum(llm_d_async_async_inflight_requests{job="async-processors",pod=~"%s",queue_name=%q})`, podNameMatcher(pods), queue)
	return queryProm(promURL, query)
}

func assertAggregateInflight(queue string, want int) {
	pods := asyncPodNames(multiGateInstance)
	gomega.EventuallyWithOffset(1, func() float64 {
		return aggregateInflightForPods(pods, queue)
	}, 15*time.Second, 250*time.Millisecond).Should(gomega.Equal(float64(want)))
}

func assertAggregateInflightNeverExceeds(queue string, limit int, duration time.Duration) {
	pods := asyncPodNames(multiGateInstance)
	gomega.ConsistentlyWithOffset(1, func() bool {
		value := aggregateInflightForPods(pods, queue)
		return math.IsNaN(value) || value <= float64(limit)
	}, duration, 250*time.Millisecond).Should(gomega.BeTrue())
}

func assertPodsInflightForQueue(pods []string, queue string, workers int) {
	query := fmt.Sprintf(`sum by (pod) (llm_d_async_async_inflight_requests{job="async-processors",pod=~"%s",queue_name=%q})`, podNameMatcher(pods), queue)
	gomega.EventuallyWithOffset(1, func() bool {
		values := queryPromVectorByLabel(promURL, query, "pod")
		if len(values) != len(pods) {
			return false
		}
		for _, pod := range pods {
			if values[pod] != float64(workers) {
				return false
			}
		}
		return true
	}, 30*time.Second, 250*time.Millisecond).Should(gomega.BeTrue(),
		"every current pod must expose its full local worker capacity")
}

func metricByPodForPods(pods []string, metric, queue string) map[string]float64 {
	query := fmt.Sprintf(`max by (pod) (%s{job="async-processors",pod=~"%s",queue_name=%q})`,
		metric, podNameMatcher(pods), queue)
	return queryPromVectorByLabel(promURL, query, "pod")
}

func waitForMetricOnPods(pods []string, metric, queue string, want int) map[string]float64 {
	var values map[string]float64
	gomega.EventuallyWithOffset(1, func() bool {
		values = metricByPodForPods(pods, metric, queue)
		if len(values) != len(pods) {
			return false
		}
		for _, pod := range pods {
			if values[pod] != float64(want) {
				return false
			}
		}
		return true
	}, 45*time.Second, time.Second).Should(gomega.BeTrue())
	return values
}

func metricSum(values map[string]float64) float64 {
	var total float64
	for _, value := range values {
		total += value
	}
	return total
}

func deduplicatedBacklogForPods(pods []string, queue string) map[string]float64 {
	matcher := podNameMatcher(pods)
	query := fmt.Sprintf(`max by (queue_id, queue_name, pool_name) (
		llm_d_async_async_broker_backlog{job="async-processors",pod=~"%s",queue_name=%q}
		and on (pod, queue_id, queue_name, pool_name)
		(llm_d_async_async_broker_backlog_source_available{job="async-processors",pod=~"%s",queue_name=%q} == 1)
	)`, matcher, queue, matcher, queue)
	return queryPromVectorByLabel(promURL, query, "queue_name")
}
