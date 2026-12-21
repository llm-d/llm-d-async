package e2e

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strconv"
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
	// Each vX.Y.Z tag of releaseRepo publishes the chart to publishedChart
	// and the image to releaseImage, both under the tag's name.
	releaseRepo    = "https://github.com/llm-d/llm-d-async"
	publishedChart = "oci://ghcr.io/llm-d/charts/llm-d-async"
	releaseImage   = "ghcr.io/llm-d/llm-d-async"
)

// The single-replica processor goes from the previous release to the build
// under test with helm upgrade and back with helm rollback while requests keep
// arriving. Both steps run the chart's default rolling update, so the old and
// the new pod share the queue for a while, and the simulator latency keeps a
// request in flight when the old pod is told to stop. The previous release is
// the newest vX.Y.Z tag of releaseRepo, installed from its published chart;
// PREVIOUS_VERSION (e.g. v1.0.0) picks another release and PREVIOUS_CHART
// another chart, such as a local checkout of that tag's charts/llm-d-async.
var _ = ginkgo.Describe("Processor upgrade from the previous release", ginkgo.Ordered, func() {
	var (
		ctx       context.Context
		prevImage string
	)

	ginkgo.BeforeAll(func() {
		ctx = context.Background()
		prevVersion := previousVersion()
		prevChart := publishedChart
		if chart := os.Getenv("PREVIOUS_CHART"); chart != "" {
			prevChart = chart
		}
		prevImage = releaseImage + ":" + prevVersion
		pullIfMissing(prevImage)
		kindLoadImage(prevImage)

		clearQueueState(ctx, upgradeRequestQueue, upgradeResultQueue)
		// helm ignores --version for a local chart; the image is set either way.
		runHelm("upgrade", "--install", upgradeRelease, prevChart, "--version", prevVersion,
			"-f", helmValuesDir+"/upgrade.yaml",
			"--set", "ap.image.repository="+releaseImage, "--set", "ap.image.tag="+prevVersion,
			"-n", nsName, "--wait", "--timeout=120s")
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

// previousVersion returns PREVIOUS_VERSION when set, else the newest vX.Y.Z
// tag of releaseRepo. Helm cannot pick the version itself: without --version
// it only considers strict semver tags, and every published tag starts with v.
func previousVersion() string {
	if v := os.Getenv("PREVIOUS_VERSION"); v != "" {
		return v
	}
	out, err := exec.Command("git", "ls-remote", "--tags", "--refs", releaseRepo).Output()
	version, ok := newestRelease(strings.Fields(string(out)))
	if err != nil || !ok {
		ginkgo.Fail(fmt.Sprintf("no previous release: no vX.Y.Z tag in %s (git ls-remote: %v); set PREVIOUS_VERSION", releaseRepo, err), 1)
	}
	return version
}

var releaseTag = regexp.MustCompile(`^refs/tags/(v(\d+)\.(\d+)\.(\d+))$`)

// newestRelease returns the highest vX.Y.Z tag among the given refs. Release
// candidates and other pre-release tags do not count.
func newestRelease(refs []string) (string, bool) {
	var newest string
	var newestNum []int
	for _, ref := range refs {
		m := releaseTag.FindStringSubmatch(ref)
		if m == nil {
			continue
		}
		num := make([]int, 3)
		for i := range num {
			num[i], _ = strconv.Atoi(m[i+2])
		}
		if newest == "" || slices.Compare(num, newestNum) > 0 {
			newest, newestNum = m[1], num
		}
	}
	return newest, newest != ""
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
