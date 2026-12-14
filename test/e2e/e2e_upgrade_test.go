package e2e

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"github.com/onsi/gomega/gexec"
)

const (
	upgradeRelease      = "upgrade"
	upgradeDeployment   = "upgrade-llm-d-async"
	upgradeRequestQueue = "upgrade-request-sortedset"
	upgradeResultQueue  = "upgrade-result-list"
	// publishedChart is where each release tag publishes the chart (#340).
	publishedChart = "oci://ghcr.io/llm-d/charts/llm-d-async"
)

// The single-replica processor goes from the previous release to the build
// under test with helm upgrade and back with helm rollback while requests keep
// arriving. Both steps run the chart's default rolling update, so the old and
// the new pod share the queue for a while, and the simulator latency keeps a
// request in flight when the old pod is told to stop. The previous release is
// the newest published chart version; PREVIOUS_RELEASE (e.g. v1.1.0) pins one.
var _ = ginkgo.Describe("Processor upgrade from the previous release", ginkgo.Ordered, func() {
	var (
		ctx       context.Context
		prevImage string
	)

	ginkgo.BeforeAll(func() {
		ctx = context.Background()
		var prevVersion string
		prevVersion, prevImage = previousRelease()
		pullIfMissing(prevImage)
		kindLoadImage(prevImage)

		clearQueueState(ctx, upgradeRequestQueue, upgradeResultQueue)
		runHelm("upgrade", "--install", upgradeRelease, publishedChart, "--version", prevVersion,
			"-f", helmValuesDir+"/upgrade.yaml", "-n", nsName, "--wait", "--timeout=120s")
		ginkgo.DeferCleanup(func() {
			runHelm("uninstall", upgradeRelease, "-n", nsName, "--wait")
			clearQueueState(ctx, upgradeRequestQueue, upgradeResultQueue)
		})
		gomega.Expect(deploymentImage(upgradeDeployment)).To(gomega.Equal(prevImage))

		ginkgo.DeferCleanup(setSimulatorLatency, time.Duration(0))
		setSimulatorLatency(time.Second)
	})

	ginkgo.It("completes every request exactly once across helm upgrade and helm rollback", func() {
		var submitted atomic.Int64
		stop, stopped := make(chan struct{}), make(chan struct{})
		go func() {
			defer ginkgo.GinkgoRecover()
			defer close(stopped)
			ticker := time.NewTicker(time.Second)
			defer ticker.Stop()
			for {
				id := fmt.Sprintf("upgrade-%04d", submitted.Load())
				enqueueMessage(ctx, rdb, upgradeRequestQueue, makeTrackedRequestMessage(id, 30*time.Minute))
				submitted.Add(1)
				select {
				case <-stop:
					return
				case <-ticker.C:
				}
			}
		}()
		stopSubmitting := sync.OnceFunc(func() { close(stop); <-stopped })
		ginkgo.DeferCleanup(stopSubmitting)
		// Results keep arriving: three more than the given count.
		resultsAfter := func(n int64) {
			gomega.EventuallyWithOffset(1, func() int64 {
				return getResultCount(ctx, rdb, upgradeResultQueue)
			}, 90*time.Second, 500*time.Millisecond).Should(gomega.BeNumerically(">=", n+3))
		}
		resultsAfter(0)

		ginkgo.By("Upgrading to the build under test")
		imageRepo, imageTag := splitImage(apImage)
		helmInstall(upgradeRelease, helmValuesDir+"/upgrade.yaml", map[string]string{
			"ap.image.repository": imageRepo,
			"ap.image.tag":        imageTag,
		})
		gomega.Expect(deploymentImage(upgradeDeployment)).To(gomega.Equal(apImage))
		resultsAfter(getResultCount(ctx, rdb, upgradeResultQueue))

		ginkgo.By("Rolling back to the previous release")
		runHelm("rollback", upgradeRelease, "-n", nsName, "--wait", "--timeout=120s")
		gomega.Expect(deploymentImage(upgradeDeployment)).To(gomega.Equal(prevImage))
		resultsAfter(getResultCount(ctx, rdb, upgradeResultQueue))

		stopSubmitting()
		assertExactResultsFromQueue(ctx, upgradeResultQueue, "upgrade-", int(submitted.Load()), 3*time.Minute)

		// Every claim was acknowledged or handed back: none is left behind.
		for _, key := range []string{upgradeRequestQueue, upgradeRequestQueue + ":claims-idx"} {
			gomega.Expect(rdb.ZCard(ctx, key).Val()).To(gomega.BeZero(), key)
		}
		for _, key := range []string{upgradeRequestQueue + ":claimed", upgradeRequestQueue + ":claim-owners"} {
			gomega.Expect(rdb.HLen(ctx, key).Val()).To(gomega.BeZero(), key)
		}
	})
})

// previousRelease returns the chart version and the image of the release to
// upgrade from: PREVIOUS_RELEASE when set, else the newest published version.
func previousRelease() (string, string) {
	args := []string{"show", "chart", publishedChart}
	if v := os.Getenv("PREVIOUS_RELEASE"); v != "" {
		args = append(args, "--version", v)
	}
	var version, appVersion string
	for _, line := range strings.Split(string(runHelm(args...)), "\n") {
		key, value, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		value = strings.Trim(strings.TrimSpace(value), `"'`)
		switch key {
		case "version":
			version = value
		case "appVersion":
			appVersion = value
		}
	}
	gomega.ExpectWithOffset(1, version).NotTo(gomega.BeEmpty(), "version of %s", publishedChart)
	gomega.ExpectWithOffset(1, appVersion).NotTo(gomega.BeEmpty(), "appVersion of %s", publishedChart)
	return version, "ghcr.io/llm-d/llm-d-async:" + appVersion
}

// runHelm runs one helm command against the Kind cluster and returns its output.
func runHelm(args ...string) []byte {
	command := exec.Command("helm", args...)
	command.Env = append(os.Environ(), "KUBECONFIG="+kindKubeconfig)
	session, err := gexec.Start(command, ginkgo.GinkgoWriter, ginkgo.GinkgoWriter)
	gomega.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred(), "helm %s", strings.Join(args, " "))
	gomega.EventuallyWithOffset(1, session).WithTimeout(180*time.Second).Should(gexec.Exit(0), "helm %s", strings.Join(args, " "))
	return session.Out.Contents()
}

// deploymentImage returns the image of the processor container in the
// deployment's pod template.
func deploymentImage(deployment string) string {
	out, err := exec.Command("kubectl", "--kubeconfig", kindKubeconfig, "-n", nsName,
		"get", "deployment", deployment, "-o", "jsonpath={.spec.template.spec.containers[0].image}").Output()
	gomega.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred())
	return string(out)
}
