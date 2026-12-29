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

	"github.com/llm-d/llm-d-async/api"
)

const (
	upgradeRelease      = "upgrade"
	upgradeDeployment   = "upgrade-llm-d-async"
	upgradeRequestQueue = "upgrade-request-sortedset"
	upgradeResultQueue  = "upgrade-result-list"
	// Each vX.Y.Z tag of releaseRepo publishes the chart to publishedChart
	// and the image to releaseImage, both under the tag's name.
	releaseRepo  = "https://github.com/llm-d/llm-d-async"
	releaseImage = "ghcr.io/llm-d/llm-d-async"
	// handoverBacklog is what each step starts with, on top of the one request
	// per second that keeps arriving. One pod needs a second per request.
	handoverBacklog = 20
)

// The single-replica processor goes from the previous release to the build
// under test with helm upgrade and back with helm rollback while requests keep
// arriving. Both steps run the chart's default rolling update, so the old and
// the new pod share the queue for a while. A backlog and the simulator latency
// keep a request in flight when the old pod is told to stop. The previous release is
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
		// Registered first: an install that times out leaves a release behind.
		ginkgo.DeferCleanup(func() {
			defer clearQueueState(ctx, upgradeRequestQueue, upgradeResultQueue)
			runHelm("uninstall", upgradeRelease, "-n", nsName, "--wait", "--ignore-not-found")
		})
		helmInstallChart(upgradeRelease, prevChart, prevVersion, helmValuesDir+"/upgrade.yaml", map[string]string{
			"ap.image.repository": releaseImage,
			"ap.image.tag":        prevVersion,
		})
		waitForOnlyPod(prevImage)

		ginkgo.DeferCleanup(setSimulatorLatency, time.Duration(0))
		setSimulatorLatency(time.Second)
	})

	ginkgo.It("completes every request exactly once across helm upgrade and helm rollback", func() {
		var submitted atomic.Int64
		submit := func(n int) {
			msgs := make([]api.RequestMessage, n)
			for i := range msgs {
				msgs[i] = makeTrackedRequestMessage(fmt.Sprintf("upgrade-%04d", submitted.Add(1)-1), 30*time.Minute)
			}
			enqueueMessages(ctx, rdb, upgradeRequestQueue, msgs...)
		}
		stop, stopped := make(chan struct{}), make(chan struct{})
		go func() {
			defer ginkgo.GinkgoRecover()
			defer close(stopped)
			ticker := time.NewTicker(time.Second)
			defer ticker.Stop()
			for {
				submit(1)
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
		submit(handoverBacklog)
		helmInstall(upgradeRelease, helmValuesDir+"/upgrade.yaml", map[string]string{
			"ap.image.repository": imageRepo,
			"ap.image.tag":        imageTag,
		})
		waitForOnlyPod(apImage)
		resultsAfter(getResultCount(ctx, rdb, upgradeResultQueue))

		ginkgo.By("Rolling back to the previous release")
		submit(handoverBacklog)
		runHelm("rollback", upgradeRelease, "-n", nsName, "--wait", "--timeout=120s")
		waitForOnlyPod(prevImage)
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
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	command := exec.CommandContext(ctx, "git", "ls-remote", "--tags", "--refs", releaseRepo)
	command.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0")
	var stderr strings.Builder
	command.Stderr = &stderr
	out, err := command.Output()
	if err != nil {
		ginkgo.Fail(fmt.Sprintf("git ls-remote %s failed, set PREVIOUS_VERSION: %v: %s", releaseRepo, err, stderr.String()), 1)
	}
	version, ok := newestRelease(strings.Fields(string(out)))
	if !ok {
		ginkgo.Fail(fmt.Sprintf("%s has no vX.Y.Z tag, set PREVIOUS_VERSION", releaseRepo), 1)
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

// runHelm runs one helm command against the Kind cluster.
func runHelm(args ...string) {
	command := exec.Command("helm", args...)
	command.Env = append(os.Environ(), "KUBECONFIG="+kindKubeconfig)
	session, err := gexec.Start(command, ginkgo.GinkgoWriter, ginkgo.GinkgoWriter)
	gomega.ExpectWithOffset(1, err).NotTo(gomega.HaveOccurred(), "helm %s", strings.Join(args, " "))
	gomega.EventuallyWithOffset(1, session).WithTimeout(180*time.Second).Should(gexec.Exit(0), "helm %s", strings.Join(args, " "))
}

// waitForOnlyPod waits until the rollout has ended and the pod of the release
// is a single one with the given image. Helm 3 returns from --wait while the
// old pod is still terminating.
func waitForOnlyPod(image string) {
	waitForDeploymentRollout(upgradeDeployment)
	gomega.EventuallyWithOffset(1, func() ([]string, error) {
		out, err := exec.Command("kubectl", "--kubeconfig", kindKubeconfig, "-n", nsName, "get", "pods",
			"-l", "app.kubernetes.io/instance="+upgradeRelease,
			"-o", `jsonpath={range .items[*]}{.spec.containers[0].image}{"\n"}{end}`).Output()
		return strings.Fields(string(out)), err
	}, 90*time.Second, time.Second).Should(gomega.Equal([]string{image}))
}
