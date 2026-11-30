package e2e

import (
	"context"
	"fmt"
	"math"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
)

var _ = ginkgo.Describe("Multi-replica metrics aggregation E2E", ginkgo.Ordered, func() {
	var ctx context.Context

	ginkgo.BeforeAll(func() {
		ctx = context.Background()
		configureMultiReplicaLifecycleScheduling()
		scaleAsyncDeployment(multiReplicaDeployment, 3)
	})

	ginkgo.BeforeEach(func() {
		ctx = context.Background()
		setSimulatorLatency(0)
		clearMultiReplicaState(ctx)
		scaleAsyncDeployment(multiReplicaDeployment, 3)
	})

	ginkgo.AfterEach(func() {
		setSimulatorLatency(0)
		clearMultiReplicaState(ctx)
	})

	ginkgo.AfterAll(func() {
		scaleAsyncDeployment(multiReplicaDeployment, 1)
	})

	ginkgo.It("sums process capacity and deduplicates shared broker backlog", func() {
		const requests = 9
		gomega.Expect(rdb.Set(ctx, multiReplicaBudgetKey, "0", 0).Err()).To(gomega.Succeed())
		for i := range requests {
			enqueueMessage(ctx, rdb, multiReplicaRequestQueue,
				makeTrackedRequestMessage(fmt.Sprintf("multi-metrics-%02d", i), 5*time.Minute))
		}

		backlogByPod := waitForMetricByPod("llm_d_async_async_broker_backlog", requests)
		gomega.Expect(backlogByPod).To(gomega.HaveLen(3))
		availabilityByPod := waitForMetricByPod("llm_d_async_async_broker_backlog_source_available", 1)
		gomega.Expect(availabilityByPod).To(gomega.HaveLen(3))

		backlogSum := metricSum(backlogByPod)
		backlogMax := metricMax(backlogByPod)
		gomega.Expect(backlogSum).To(gomega.Equal(float64(3*requests)),
			"summing replica observations must demonstrate the over-count")
		gomega.Expect(backlogMax).To(gomega.Equal(float64(requests)),
			"max must recover the shared broker queue depth")

		workerByPod := metricByPod("llm_d_async_async_pool_worker_limit", "")
		gomega.Eventually(func() int {
			workerByPod = metricByPod("llm_d_async_async_pool_worker_limit", "")
			return len(workerByPod)
		}, 30*time.Second, time.Second).Should(gomega.Equal(3))
		gomega.Expect(metricSum(workerByPod)).To(gomega.Equal(float64(3*multiReplicaWorkers)),
			"process-local worker limits must be summed")

		setSimulatorLatency(5 * time.Second)
		gomega.Expect(rdb.Set(ctx, multiReplicaBudgetKey, "1", 0).Err()).To(gomega.Succeed())
		gomega.Eventually(func() float64 {
			return queryProm(promURL, fmt.Sprintf(
				`sum(llm_d_async_async_inflight_requests{job="async-processors",pod=~"%s-.*",queue_name=%q})`,
				multiReplicaInstance, multiReplicaRequestQueue))
		}, 30*time.Second, 250*time.Millisecond).Should(gomega.Equal(float64(3*multiReplicaWorkers)),
			"in-flight work owned by separate pods must be summed")

		assertExactTerminalResults(ctx, "multi-metrics-", requests, 45*time.Second)
		assertSimulatorDispatchesExactlyOnce("multi-metrics-", requests)
	})
})

func metricByPod(metric, queue string) map[string]float64 {
	selector := fmt.Sprintf(`job="async-processors",pod=~"%s-.*"`, multiReplicaInstance)
	if queue != "" {
		selector += fmt.Sprintf(`,queue_name=%q`, queue)
	}
	query := fmt.Sprintf(`max by (pod) (%s{%s})`, metric, selector)
	return queryPromVectorByLabel(promURL, query, "pod")
}

func waitForMetricByPod(metric string, want float64) map[string]float64 {
	var values map[string]float64
	gomega.EventuallyWithOffset(1, func() bool {
		values = metricByPod(metric, multiReplicaRequestQueue)
		if len(values) != 3 {
			return false
		}
		for _, value := range values {
			if value != want {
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

func metricMax(values map[string]float64) float64 {
	maximum := math.Inf(-1)
	for _, value := range values {
		maximum = math.Max(maximum, value)
	}
	return maximum
}
