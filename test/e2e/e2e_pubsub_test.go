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
	pubsubDeployment = "pubsub-llm-d-async"
	pubsubInstance   = "pubsub"
	pubsubWorkers    = 2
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

	ginkgo.It("completes a shared batch with three subscribers", func() {
		const requests = 18
		pods := asyncPodNames(pubsubInstance)
		gomega.Expect(pods).To(gomega.HaveLen(3))
		// Hold dispatched requests so the three subscribers share one live batch
		// before terminal results are allowed through.
		setEnvoyFaultDelay(envoyAdminURL, 100)

		messages := make([]api.RequestMessage, 0, requests)
		for i := range requests {
			messages = append(messages, makeTrackedRequestMessage(fmt.Sprintf("pubsub-multi-%02d", i), 5*time.Minute))
		}
		enqueuePubSubMessages(ctx, pubsubClient, pubsubRequestTopic, messages...)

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
		setEnvoyFaultDelay(envoyAdminURL, 100)

		enqueuePubSubMessage(ctx, pubsubClient, pubsubRequestTopic,
			makeTrackedRequestMessage("pubsub-takeover-00", 5*time.Minute))
		gomega.Consistently(func() *api.ResultMessage {
			return popPubSubResult(ctx, pubsubClient, pubsubResultSub)
		}, 3*time.Second, time.Second).Should(gomega.BeNil())

		// Add a live subscriber before forcibly removing the only possible owner.
		scaleAsyncDeployment(pubsubDeployment, 2)
		deleteAsyncPod(claimant[0])
		setEnvoyFaultDelay(envoyAdminURL, 0)

		assertExactPubSubResults(ctx, "pubsub-takeover-", 1, 90*time.Second)
		assertSimulatorDispatchesExactlyOnce("pubsub-takeover-", 1)
	})
})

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
