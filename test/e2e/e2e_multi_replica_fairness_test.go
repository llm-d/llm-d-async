package e2e

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"

	"github.com/llm-d/llm-d-async/api"
)

const (
	fairnessDeployment = "multi-fairness-llm-d-async"
	fairnessQueueA     = "multi-fairness-a"
	fairnessQueueB     = "multi-fairness-b"
	fairnessResults    = "multi-fairness-results"
	fairnessBudgetKey  = "multi-fairness-budget"
)

var _ = ginkgo.Describe("Multi-replica fairness E2E", ginkgo.Ordered, func() {
	var ctx context.Context

	ginkgo.BeforeAll(func() {
		ctx = context.Background()
		scaleAsyncDeployment(fairnessDeployment, 3)
	})

	ginkgo.BeforeEach(func() {
		ctx = context.Background()
		clearFairnessState(ctx)
	})

	ginkgo.AfterEach(func() {
		clearFairnessState(ctx)
	})

	ginkgo.AfterAll(func() {
		scaleAsyncDeployment(fairnessDeployment, 1)
	})

	ginkgo.It("measures early random-robin balance without claiming global ordering", func() {
		const perQueue = 24
		gomega.Expect(rdb.Set(ctx, fairnessBudgetKey, "0", 0).Err()).To(gomega.Succeed())
		enqueueMessages(ctx, rdb, fairnessQueueA, trackedMessages("fair-a-", perQueue)...)
		enqueueMessages(ctx, rdb, fairnessQueueB, trackedMessages("fair-b-", perQueue)...)
		gomega.Expect(rdb.Set(ctx, fairnessBudgetKey, "1", 0).Err()).To(gomega.Succeed())

		gomega.Eventually(func() int64 {
			return getResultCount(ctx, rdb, fairnessResults)
		}, 60*time.Second, 250*time.Millisecond).Should(gomega.Equal(int64(2 * perQueue)))

		seen := make(map[string]struct{}, 2*perQueue)
		firstHalfA := 0
		for i := range 2 * perQueue {
			result := popResult(ctx, rdb, fairnessResults)
			gomega.Expect(result).NotTo(gomega.BeNil())
			gomega.Expect(result.StatusCode).To(gomega.Equal(http.StatusOK))
			gomega.Expect(seen).NotTo(gomega.HaveKey(result.ID))
			seen[result.ID] = struct{}{}
			if i < perQueue && strings.HasPrefix(result.ID, "fair-a-") {
				firstHalfA++
			}
		}
		gomega.Expect(seen).To(gomega.HaveLen(2 * perQueue))
		gomega.Expect(firstHalfA).To(gomega.BeNumerically(">=", 6))
		gomega.Expect(firstHalfA).To(gomega.BeNumerically("<=", 18),
			"both continuously backlogged queues must make progress in the early half")
		assertSimulatorDispatchesExactlyOnce("fair-a-", perQueue)
		assertSimulatorDispatchesExactlyOnce("fair-b-", perQueue)
	})

	ginkgo.It("preserves tier-priority progress across three local schedulers", func() {
		const nLow, nHigh = 36, 12
		scaleAsyncDeployment("mt-merge-llm-d-async", 3)
		ginkgo.DeferCleanup(func() {
			scaleAsyncDeployment("mt-merge-llm-d-async", 1)
			for _, key := range []string{
				mtMergeHiQueue, mtMergeLoQueue, mtMergeResults,
				mtMergePrefix + "team:hi-multi", mtMergePrefix + "team:lo-multi",
			} {
				rdb.Del(ctx, key) //nolint:errcheck
			}
		})
		for _, key := range []string{
			mtMergeHiQueue, mtMergeLoQueue, mtMergeResults,
			mtMergePrefix + "team:hi-multi", mtMergePrefix + "team:lo-multi",
		} {
			rdb.Del(ctx, key) //nolint:errcheck
		}

		// Low-tier traffic is classified overflow while high-tier traffic is
		// reserved. Each replica owns a local priority scheduler, so this checks
		// aggregate early progress rather than claiming a global total order.
		gomega.Expect(rdb.Set(ctx, mtMergePrefix+"team:lo-multi", "1", 5*time.Minute).Err()).To(gomega.Succeed())
		enqueueMessages(ctx, rdb, mtMergeLoQueue, makeTeamMessages("lo-multi", nLow)...)
		enqueueMessages(ctx, rdb, mtMergeHiQueue, makeTeamMessages("hi-multi", nHigh)...)

		gomega.Eventually(func() int64 {
			return getResultCount(ctx, rdb, mtMergeResults)
		}, 90*time.Second, 250*time.Millisecond).Should(gomega.Equal(int64(nLow + nHigh)))

		seen := make(map[string]struct{}, nLow+nHigh)
		highInFirstHalf := 0
		for i := range nLow + nHigh {
			result := popResult(ctx, rdb, mtMergeResults)
			gomega.Expect(result).NotTo(gomega.BeNil())
			gomega.Expect(result.StatusCode).To(gomega.Equal(http.StatusOK))
			gomega.Expect(seen).NotTo(gomega.HaveKey(result.ID))
			seen[result.ID] = struct{}{}
			if i < (nLow+nHigh)/2 && strings.HasPrefix(result.ID, "hi-multi-") {
				highInFirstHalf++
			}
		}
		gomega.Expect(seen).To(gomega.HaveLen(nLow + nHigh))
		gomega.Expect(highInFirstHalf).To(gomega.BeNumerically(">=", 8),
			"reserved traffic must make strong early progress across local priority schedulers")
		assertSimulatorDispatchesExactlyOnce("hi-multi-", nHigh)
		assertSimulatorDispatchesExactlyOnce("lo-multi-", nLow)
	})
})

func clearFairnessState(ctx context.Context) {
	clearQueueState(ctx, fairnessQueueA, fairnessResults)
	clearQueueState(ctx, fairnessQueueB, fairnessResults)
	rdb.Del(ctx, fairnessBudgetKey) //nolint:errcheck
}

func trackedMessages(prefix string, count int) []api.RequestMessage {
	msgs := make([]api.RequestMessage, 0, count)
	for i := range count {
		msgs = append(msgs, makeTrackedRequestMessage(fmt.Sprintf("%s%02d", prefix, i), 5*time.Minute))
	}
	return msgs
}
