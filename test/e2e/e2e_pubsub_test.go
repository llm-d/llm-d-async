package e2e

import (
	"context"
	"fmt"
	"time"

	"github.com/llm-d/llm-d-async/api"
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
)

const (
	pubsubDeployment  = "pubsub-llm-d-async"
	pubsubInstance    = "pubsub"
	pubsubWorkers     = 3
	pubsubOutstanding = 2
)

var _ = ginkgo.Describe("GCP PubSub Integration", func() {
	var ctx context.Context

	ginkgo.BeforeEach(func() {
		ctx = context.Background()
		setSimWaitingRequests(simAdminURL, 0)
		setEnvoyFaultAbort(envoyAdminURL, 0)
		recreatePubSubSubscription(ctx, pubsubClient, pubsubProjectID, pubsubResultSub, pubsubResultTopic)
	})

	ginkgo.AfterEach(func() {
		setEnvoyFaultAbort(envoyAdminURL, 0)
		setEnvoyFaultDelay(envoyAdminURL, 0)
	})

	ginkgo.It("processes a message end-to-end via GCP PubSub", func() {
		msg := makeRequestMessage("pubsub-e2e-1", 5*time.Minute)
		enqueuePubSubMessage(ctx, pubsubClient, pubsubRequestTopic, msg)

		var result *api.ResultMessage
		gomega.Eventually(func() *api.ResultMessage {
			result = popPubSubResult(ctx, pubsubClient, pubsubResultSub)
			return result
		}, 60*time.Second, 1*time.Second).ShouldNot(gomega.BeNil())

		gomega.Expect(result.ID).To(gomega.Equal("pubsub-e2e-1"))
	})

	ginkgo.It("processes multiple messages via GCP PubSub", func() {
		msg1 := makeRequestMessage("pubsub-batch-1", 5*time.Minute)
		msg2 := makeRequestMessage("pubsub-batch-2", 5*time.Minute)
		msg3 := makeRequestMessage("pubsub-batch-3", 5*time.Minute)
		enqueuePubSubMessages(ctx, pubsubClient, pubsubRequestTopic, msg1, msg2, msg3)

		ids := []string{"pubsub-batch-1", "pubsub-batch-2", "pubsub-batch-3"}

		collected := make(map[string]bool)
		for i := 0; i < len(ids); i++ {
			var result *api.ResultMessage
			gomega.Eventually(func() *api.ResultMessage {
				result = popPubSubResult(ctx, pubsubClient, pubsubResultSub)
				return result
			}, 60*time.Second, 1*time.Second).ShouldNot(gomega.BeNil())

			collected[result.ID] = true
		}

		for _, id := range ids {
			gomega.Expect(collected).To(gomega.HaveKey(id))
		}
	})

	ginkgo.It("accepts messages carrying caller attributes via GCP PubSub", func() {
		msg := makeRequestMessage("pubsub-attr-1", 5*time.Minute)
		msg.Metadata = map[string]string{
			"custom-key": "custom-value",
		}
		enqueuePubSubMessage(ctx, pubsubClient, pubsubRequestTopic, msg)

		var result *api.ResultMessage
		gomega.Eventually(func() *api.ResultMessage {
			result = popPubSubResult(ctx, pubsubClient, pubsubResultSub)
			return result
		}, 60*time.Second, 1*time.Second).ShouldNot(gomega.BeNil())

		gomega.Expect(result.ID).To(gomega.Equal("pubsub-attr-1"))
	})

	ginkgo.It("retries on 5xx from the inference backend via GCP PubSub", func() {
		// Enable 100% fault injection so the first attempt fails with 503.
		setEnvoyFaultAbort(envoyAdminURL, 100)

		msg := makeRequestMessage("pubsub-retry-msg", 5*time.Minute)
		enqueuePubSubMessage(ctx, pubsubClient, pubsubRequestTopic, msg)

		// Message should not be delivered while faults are active.
		gomega.Consistently(func() *api.ResultMessage {
			return popPubSubResult(ctx, pubsubClient, pubsubResultSub)
		}, 5*time.Second, 1*time.Second).Should(gomega.BeNil())

		// Disable fault injection so retries succeed.
		setEnvoyFaultAbort(envoyAdminURL, 0)

		var result *api.ResultMessage
		gomega.Eventually(func() *api.ResultMessage {
			result = popPubSubResult(ctx, pubsubClient, pubsubResultSub)
			return result
		}, 120*time.Second, 1*time.Second).ShouldNot(gomega.BeNil())

		gomega.Expect(result.ID).To(gomega.Equal("pubsub-retry-msg"))
	})
})

var _ = ginkgo.Describe("GCP PubSub multi-replica E2E", ginkgo.Ordered, func() {
	var ctx context.Context

	ginkgo.BeforeAll(func() {
		ctx = context.Background()
		scaleAsyncDeployment(pubsubDeployment, 3)
	})

	ginkgo.BeforeEach(func() {
		ctx = context.Background()
		setEnvoyFaultDelay(envoyAdminURL, 0)
		setSimulatorLatency(0)
		recreatePubSubSubscription(ctx, pubsubClient, pubsubProjectID, pubsubResultSub, pubsubResultTopic)
		scaleAsyncDeployment(pubsubDeployment, 3)
	})

	ginkgo.AfterEach(func() {
		setEnvoyFaultDelay(envoyAdminURL, 0)
		setSimulatorLatency(0)
	})

	ginkgo.AfterAll(func() {
		scaleAsyncDeployment(pubsubDeployment, 1)
	})

	ginkgo.It("completes a shared backlog with three ready subscribers", func() {
		const requests = 18
		// Preload one shared backlog, then start three fresh subscribers together.
		// This avoids giving an incumbent streaming pull an artificial head start.
		scaleAsyncDeployment(pubsubDeployment, 0)
		setEnvoyFaultDelay(envoyAdminURL, 100)

		messages := make([]api.RequestMessage, 0, requests)
		for i := range requests {
			messages = append(messages, makeTrackedRequestMessage(fmt.Sprintf("pubsub-multi-%02d", i), 5*time.Minute))
		}
		enqueuePubSubMessages(ctx, pubsubClient, pubsubRequestTopic, messages...)

		scaleAsyncDeployment(pubsubDeployment, 3)
		pods := asyncPodNames(pubsubInstance)
		gomega.Expect(pods).To(gomega.HaveLen(3))
		assertWorkerLimits(pubsubInstance, len(pods), pubsubWorkers)
		assertPubSubDeliveryCapped(pods)
		gomega.Consistently(func() bool {
			return pubsubDeliveryWithinLimit(pods)
		}, 6*time.Second, time.Second).Should(gomega.BeTrue(),
			"active subscribers must remain capped by batch_size below worker capacity")

		gomega.Consistently(func() *api.ResultMessage {
			return popPubSubResult(ctx, pubsubClient, pubsubResultSub)
		}, 3*time.Second, time.Second).Should(gomega.BeNil())

		setEnvoyFaultDelay(envoyAdminURL, 0)
		assertExactPubSubResults(ctx, "pubsub-multi-", requests, 90*time.Second)
		assertSimulatorDispatchesExactlyOnce("pubsub-multi-", requests)
	})

	ginkgo.It("redelivers an unacked request when its subscriber terminates", func() {
		scaleAsyncDeployment(pubsubDeployment, 1)
		claimant := asyncPodNames(pubsubInstance)
		gomega.Expect(claimant).To(gomega.HaveLen(1))
		assertWorkerLimits(pubsubInstance, len(claimant), pubsubWorkers)
		assertPubSubPodsIdle(claimant)
		dispatchBaseline := pubsubMetricByPod(claimant, "llm_d_async_async_dispatched_requests_total")
		setEnvoyFaultDelay(envoyAdminURL, 100)

		enqueuePubSubMessage(ctx, pubsubClient, pubsubRequestTopic,
			makeTrackedRequestMessage("pubsub-takeover-00", 5*time.Minute))
		assertPubSubPodsHolding(claimant, dispatchBaseline, 1)

		// Add a live subscriber before forcibly removing the only possible owner.
		scaleAsyncDeployment(pubsubDeployment, 2)
		currentPods := asyncPodNames(pubsubInstance)
		gomega.Expect(currentPods).To(gomega.HaveLen(2))
		gomega.Expect(currentPods).To(gomega.ContainElement(claimant[0]))
		gomega.Expect(pubsubMetricByPod(claimant, "llm_d_async_async_inflight_requests")).To(
			gomega.Equal(metricValues(claimant, 1)),
			"the original subscriber must still hold the unacked request immediately before deletion")
		deleteAsyncPod(claimant[0])
		setEnvoyFaultDelay(envoyAdminURL, 0)

		assertExactPubSubResults(ctx, "pubsub-takeover-", 1, 90*time.Second)
		assertSimulatorDispatchesExactlyOnce("pubsub-takeover-", 1)
	})
})

func pubsubMetricByPod(pods []string, metric string) map[string]float64 {
	query := fmt.Sprintf(`sum by (pod) (%s{job="async-processors",pod=~"%s",queue_name=%q})`,
		metric, podNameMatcher(pods), pubsubRequestSub)
	return queryPromVectorByLabel(promURL, query, "pod")
}

func metricValues(pods []string, value int) map[string]float64 {
	values := make(map[string]float64, len(pods))
	for _, pod := range pods {
		values[pod] = float64(value)
	}
	return values
}

func assertPubSubPodsIdle(pods []string) {
	gomega.EventuallyWithOffset(1, func() bool {
		inflight := pubsubMetricByPod(pods, "llm_d_async_async_inflight_requests")
		for _, pod := range pods {
			if inflight[pod] != 0 {
				return false
			}
		}
		return true
	}, 30*time.Second, time.Second).Should(gomega.BeTrue(),
		"every current subscriber must start with no in-flight requests")
}

func assertPubSubPodsHolding(pods []string, dispatchBaseline map[string]float64, want int) {
	var dispatched, inflight map[string]float64
	gomega.EventuallyWithOffset(1, func() bool {
		dispatched = pubsubMetricByPod(pods, "llm_d_async_async_dispatched_requests_total")
		inflight = pubsubMetricByPod(pods, "llm_d_async_async_inflight_requests")
		for _, pod := range pods {
			if dispatched[pod] <= dispatchBaseline[pod] || inflight[pod] != float64(want) {
				return false
			}
		}
		return true
	}, 30*time.Second, time.Second).Should(gomega.BeTrue(), func() string {
		return fmt.Sprintf("every selected subscriber must newly dispatch and hold %d requests: baseline=%v dispatched=%v inflight=%v",
			want, dispatchBaseline, dispatched, inflight)
	})
}

func assertPubSubDeliveryCapped(pods []string) {
	gomega.EventuallyWithOffset(1, func() bool {
		return pubsubDeliveryWithinLimit(pods)
	}, 30*time.Second, time.Second).Should(gomega.BeTrue(),
		"at least one subscriber must newly dispatch up to batch_size without exceeding it")
}

func pubsubDeliveryWithinLimit(pods []string) bool {
	dispatched := pubsubMetricByPod(pods, "llm_d_async_async_dispatched_requests_total")
	inflight := pubsubMetricByPod(pods, "llm_d_async_async_inflight_requests")
	atLimit := false
	for _, pod := range pods {
		if inflight[pod] > float64(pubsubOutstanding) {
			return false
		}
		if dispatched[pod] > 0 && inflight[pod] == float64(pubsubOutstanding) {
			atLimit = true
		}
	}
	return atLimit
}

func assertExactPubSubResults(ctx context.Context, prefix string, want int, timeout time.Duration) {
	seen := make(map[string]int, want)
	deadline := time.Now().Add(timeout)
	for len(seen) < want && time.Now().Before(deadline) {
		result := popPubSubResult(ctx, pubsubClient, pubsubResultSub)
		if result == nil {
			continue
		}
		gomega.Expect(result.ID).To(gomega.HavePrefix(prefix))
		seen[result.ID]++
		gomega.Expect(seen[result.ID]).To(gomega.Equal(1), "duplicate terminal result for %s", result.ID)
	}
	gomega.Expect(seen).To(gomega.HaveLen(want))

	// Continue past the normal ack/redelivery interval so a duplicate cannot
	// hide immediately behind the final expected result.
	gomega.Consistently(func() *api.ResultMessage {
		return popPubSubResult(ctx, pubsubClient, pubsubResultSub)
	}, 12*time.Second, time.Second).Should(gomega.BeNil())
}
