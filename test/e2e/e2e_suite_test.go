package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"github.com/onsi/gomega/gexec"
	"sigs.k8s.io/controller-runtime/pkg/client/config"
	k8slog "sigs.k8s.io/controller-runtime/pkg/log"

	"cloud.google.com/go/pubsub/v2"
	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	kindClusterName = "e2e-integration-tests"
	nsName          = "e2e-integration"

	// defaultRouterRelease is the llm-d-router release whose EPP image and CRDs
	// the suite uses unless EPP_IMAGE or ROUTER_VERSION is set. v1.1.0 is the
	// first release with EndpointPickerConfig at llm-d.ai/v1. Keep the image
	// and the CRDs on the same release.
	defaultRouterRelease = "v1.1.0"

	// Manifests
	redisManifest      = "./yaml/redis.yaml"
	pubsubManifest     = "./yaml/pubsub.yaml"
	simManifest        = "./yaml/sim.yaml"
	eppManifest        = "./yaml/epp.yaml"
	eppConfigNoFC      = "./yaml/epp-config-no-fc.yaml"
	eppConfigFC        = "./yaml/epp-config-fc.yaml"
	simDeployManifest  = "./yaml/sim-deploy.yaml"
	envoyManifest      = "./yaml/envoy.yaml"
	prometheusManifest = "./yaml/prometheus.yaml"
	jaegerManifest     = "./yaml/jaeger.yaml"

	// Helm chart and per-instance values for llm-d-async deployments.
	chartPath      = "../../charts/llm-d-async"
	publishedChart = "oci://ghcr.io/llm-d/charts/llm-d-async"
	helmValuesDir  = "./helm"
)

var (
	redisPort      string = getEnvString("E2E_INTEGRATION_REDIS_PORT", "30480")
	pubsubPort     string = getEnvString("E2E_INTEGRATION_PUBSUB_PORT", "30485")
	promPort       string = getEnvString("E2E_INTEGRATION_PROM_PORT", "30491")
	simPort        string = getEnvString("E2E_INTEGRATION_SIM_PORT", "30490")
	envoyPort      string = getEnvString("E2E_INTEGRATION_ENVOY_PORT", "30492")
	envoyAdminPort string = getEnvString("E2E_INTEGRATION_ENVOY_ADMIN_PORT", "30493")
	jaegerPort     string = getEnvString("E2E_INTEGRATION_JAEGER_PORT", "30494")

	containerRuntime = detectContainerRuntime()
	apImage          = getEnvString("AP_IMAGE", "ghcr.io/llm-d/llm-d-async:e2e-test")
	oldAPImage       = getEnvString("OLD_AP_IMAGE", "ghcr.io/llm-d/llm-d-async:v0.10.0")
	oldAPChart       = getEnvString("OLD_AP_CHART", publishedChart)
	eppImage         = getEnvString("EPP_IMAGE", "ghcr.io/llm-d/llm-d-router-endpoint-picker:"+defaultRouterRelease)
	// gaieVersion selects the gateway-api-inference-extension release whose
	// CRDs are fetched; decoupled from the EPP image tag because the image now
	// comes from llm-d-router, which pins its own gaie version in go.mod.
	gaieVersion      = getEnvString("GAIE_VERSION", "v1.6.2")
	simImage         = getEnvString("SIM_IMAGE", "ghcr.io/llm-d/llm-d-inference-sim:v0.10.0")
	redisImage       = getEnvString("REDIS_IMAGE", "valkey/valkey:8-alpine")
	pubsubImage      = getEnvString("PUBSUB_IMAGE", "gcr.io/google.com/cloudsdktool/google-cloud-cli:emulators")
	kindNodeImage    = getEnvString("KIND_NODE_IMAGE", "kindest/node:v1.32.2@sha256:f226345927d7e348497136874b6d207e0b32cc52154ad8323129352923a3142f")
	multiReplicaOnly = getEnvString("E2E_MULTI_REPLICA_ONLY", "false") == "true"
	pubsubOnly       = getEnvString("E2E_PUBSUB_ONLY", "false") == "true"
	gaieRoot         = os.Getenv("GAIE_ROOT")
	routerRoot       = os.Getenv("ROUTER_ROOT")
	routerVersion    = getEnvString("ROUTER_VERSION", defaultRouterRelease)
	simRoot          = os.Getenv("SIM_ROOT")

	// kindKubeconfig is an isolated kubeconfig file for the Kind cluster,
	// so we never modify the user's default ~/.kube/config or current context.
	kindKubeconfig string

	rdb           *redis.Client
	pubsubClient  *pubsub.Client
	promURL       string
	simAdminURL   string
	envoyURL      string
	envoyAdminURL string
	jaegerURL     string
)

// getEnvString preserves an explicitly set empty value, matching the previous GAIE helper.
func getEnvString(key, fallback string) string {
	value, ok := os.LookupEnv(key)
	if !ok {
		ginkgo.GinkgoLogr.Info("Environment variable not set, using default value", "key", key, "defaultValue", fallback)
		return fallback
	}
	ginkgo.GinkgoLogr.Info("Successfully loaded environment variable", "key", key, "value", value)
	return value
}

func TestEndToEnd(t *testing.T) {
	gomega.RegisterFailHandler(ginkgo.Fail)
	ginkgo.RunSpecs(t,
		"End To End Test Suite",
	)
}

var _ = ginkgo.BeforeSuite(func() {
	setupK8sCluster()
	gomega.Expect(os.Setenv("KUBECONFIG", kindKubeconfig)).To(gomega.Succeed())
	gomega.Expect(os.Setenv("PUBSUB_EMULATOR_HOST", "localhost:"+pubsubPort)).To(gomega.Succeed())
	setupK8sClient()
	configureE2ENodes()
	setupNameSpace()
	applyManifests()
	setupClients()
})

var _ = ginkgo.AfterSuite(func() {
	if pubsubClient != nil {
		pubsubClient.Close() //nolint:errcheck
	}
	if rdb != nil {
		rdb.Close() //nolint:errcheck
	}

	skipCleanup := getEnvString("E2E_SKIP_CLEANUP", "false")
	if skipCleanup == "true" {
		fmt.Println("Skipping cluster cleanup (E2E_SKIP_CLEANUP=true)")
		return
	}

	ginkgo.By("Deleting kind cluster " + kindClusterName)
	command := exec.Command("kind", "delete", "cluster", "--name", kindClusterName,
		"--kubeconfig", kindKubeconfig)
	session, err := gexec.Start(command, ginkgo.GinkgoWriter, ginkgo.GinkgoWriter)
	if err != nil {
		ginkgo.GinkgoLogr.Error(err, "Failed to delete kind cluster")
	} else {
		gomega.Eventually(session).WithTimeout(60 * time.Second).Should(gexec.Exit())
	}
})

// detectContainerRuntime returns the container runtime to use.
// Priority: CONTAINER_TOOL env > CONTAINER_RUNTIME env > docker (if daemon running) > podman.
func detectContainerRuntime() string {
	if tool := os.Getenv("CONTAINER_TOOL"); tool != "" {
		return tool
	}
	if tool := os.Getenv("CONTAINER_RUNTIME"); tool != "" {
		return tool
	}
	if _, err := exec.LookPath("docker"); err == nil {
		if exec.Command("docker", "info").Run() == nil {
			return "docker"
		}
	}
	if _, err := exec.LookPath("podman"); err == nil {
		return "podman"
	}
	return "docker"
}

func pullIfMissing(image string) {
	inspectCmd := exec.Command(containerRuntime, "image", "inspect", image)
	// always pull "main" image instead of using a stale local copy.
	if err := inspectCmd.Run(); err == nil && !strings.HasSuffix(image, ":main") {
		ginkgo.By("Image " + image + " already exists locally, skipping pull")
		return
	}

	ginkgo.By("Pulling image " + image)
	command := exec.Command(containerRuntime, "pull", image)
	session, err := gexec.Start(command, ginkgo.GinkgoWriter, ginkgo.GinkgoWriter)
	gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
	gomega.Eventually(session).WithTimeout(600 * time.Second).Should(gexec.Exit(0))
}

func defaultSimulatorArgs() []string {
	return []string{
		"--model", "test-model",
		"--port", "8000",
		"--fake-metrics", `{"kv-cache-usage": 0, "waiting-requests": 0, "running-requests": 0}`,
		"--log-http",
	}
}

func loadEPPImage() {
	if routerRoot != "" {
		ginkgo.By("Building EPP image from " + routerRoot)
		command := exec.Command(containerRuntime, "build", "-f", filepath.Join(routerRoot, "Dockerfile.epp"), "-t", eppImage, routerRoot)
		session, err := gexec.Start(command, ginkgo.GinkgoWriter, ginkgo.GinkgoWriter)
		gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
		gomega.Eventually(session).WithTimeout(600 * time.Second).Should(gexec.Exit(0))
	} else {
		pullIfMissing(eppImage)
	}

	kindLoadImage(eppImage)
}

func setupK8sCluster() {
	kindKubeconfig = filepath.Join(os.TempDir(), "kind-kubeconfig-"+kindClusterName)

	// Check if cluster already exists
	checkCmd := exec.Command("kind", "get", "clusters")
	output, err := checkCmd.Output()
	if err == nil && strings.Contains(string(output), kindClusterName) {
		ginkgo.By("Kind cluster " + kindClusterName + " already exists, rebuilding and loading llm-d-async image")
		command := buildImageCommand(apImage, projectRoot())
		session, err := gexec.Start(command, ginkgo.GinkgoWriter, ginkgo.GinkgoWriter)
		gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
		gomega.Eventually(session).WithTimeout(600 * time.Second).Should(gexec.Exit(0))
		kindLoadImageOnAllNodes(apImage)
		loadEPPImage()
		if !multiReplicaOnly && !pubsubOnly {
			pullIfMissing(oldAPImage)
			kindLoadImage(oldAPImage)
		}
		return
	}

	if containerRuntime == "podman" {
		ginkgo.By("Setting KIND_EXPERIMENTAL_PROVIDER=podman")
		os.Setenv("KIND_EXPERIMENTAL_PROVIDER", "podman") //nolint:errcheck
	}

	ginkgo.By("Creating Kind cluster " + kindClusterName)
	command := exec.Command("kind", "create", "cluster", "--name", kindClusterName,
		"--kubeconfig", kindKubeconfig, "--image", kindNodeImage,
		"--wait", "120s", "--config", "-")
	stdin, err := command.StdinPipe()
	gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
	go func() {
		defer func() {
			gomega.Expect(stdin.Close()).To(gomega.Succeed())
		}()
		cfg := strings.ReplaceAll(kindClusterConfig, "${REDIS_PORT}", redisPort)
		cfg = strings.ReplaceAll(cfg, "${PUBSUB_PORT}", pubsubPort)
		cfg = strings.ReplaceAll(cfg, "${PROM_PORT}", promPort)
		cfg = strings.ReplaceAll(cfg, "${SIM_PORT}", simPort)
		cfg = strings.ReplaceAll(cfg, "${ENVOY_PORT}", envoyPort)
		cfg = strings.ReplaceAll(cfg, "${ENVOY_ADMIN_PORT}", envoyAdminPort)
		cfg = strings.ReplaceAll(cfg, "${JAEGER_PORT}", jaegerPort)
		_, err := io.WriteString(stdin, cfg)
		gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
	}()
	session, err := gexec.Start(command, ginkgo.GinkgoWriter, ginkgo.GinkgoWriter)
	gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
	gomega.Eventually(session).WithTimeout(600 * time.Second).Should(gexec.Exit(0))

	ginkgo.By("Building llm-d-async image")
	command = buildImageCommand(apImage, projectRoot())
	session, err = gexec.Start(command, ginkgo.GinkgoWriter, ginkgo.GinkgoWriter)
	gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
	gomega.Eventually(session).WithTimeout(600 * time.Second).Should(gexec.Exit(0))

	loadEPPImage()

	if simRoot != "" {
		ginkgo.By("Building sim image from " + simRoot)
		command = buildImageCommand(simImage, simRoot)
		session, err = gexec.Start(command, ginkgo.GinkgoWriter, ginkgo.GinkgoWriter)
		gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
		gomega.Eventually(session).WithTimeout(600 * time.Second).Should(gexec.Exit(0))
	} else {
		pullIfMissing(simImage)
	}

	kindLoadImageOnAllNodes(apImage)
	kindLoadImage(simImage)

	if !multiReplicaOnly && !pubsubOnly {
		pullIfMissing(oldAPImage)
		kindLoadImage(oldAPImage)
	}

	pullIfMissing(redisImage)
	kindLoadImage(redisImage)

	if !multiReplicaOnly {
		pullIfMissing(pubsubImage)
		kindLoadImage(pubsubImage)
	}

	pullIfMissing("docker.io/envoyproxy/envoy:distroless-v1.33.2")
	kindLoadImage("docker.io/envoyproxy/envoy:distroless-v1.33.2")

	pullIfMissing("prom/prometheus:v2.53.0")
	kindLoadImage("prom/prometheus:v2.53.0")

	if !multiReplicaOnly {
		pullIfMissing("jaegertracing/all-in-one:1.76.0")
		kindLoadImage("jaegertracing/all-in-one:1.76.0")
	}

	// The sim image is pulled with imagePullPolicy: Always directly by the cluster.
}

// buildImageCommand builds image into the local image store.
func buildImageCommand(image, dir string) *exec.Cmd {
	args := []string{"build", "-t", image}
	if containerRuntime == "docker" {
		args = append(args, "--load")
	}
	return exec.Command(containerRuntime, append(args, dir)...)
}

func kindLoadImage(image string) {
	kindLoadImageToNodes(image, false)
}

func kindLoadImageOnAllNodes(image string) {
	kindLoadImageToNodes(image, true)
}

func kindLoadImageToNodes(image string, includeWorkers bool) {
	ginkgo.By(fmt.Sprintf("Loading %s into the cluster %s (runtime=%s)", image, kindClusterName, containerRuntime))

	nodes := []string{kindClusterName + "-control-plane"}
	if includeWorkers {
		out, err := exec.Command("kind", "get", "nodes", "--name", kindClusterName).Output()
		gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
		nodes = strings.Fields(string(out))
	}

	if containerRuntime == "podman" {
		// Podman: tag unqualified images so kind can find them, then pipe via
		// podman save | kind load image-archive.
		qualifiedImage := image
		if !strings.Contains(image, "/") {
			qualifiedImage = "docker.io/library/" + image
			cmd := exec.Command("podman", "tag", image, qualifiedImage)
			session, err := gexec.Start(cmd, ginkgo.GinkgoWriter, ginkgo.GinkgoWriter)
			gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
			gomega.Eventually(session).WithTimeout(60 * time.Second).Should(gexec.Exit(0))
		}

		shell := fmt.Sprintf("podman save --format docker-archive %s | kind load image-archive /dev/stdin --name %s --nodes %s",
			qualifiedImage, kindClusterName, strings.Join(nodes, ","))
		command := exec.Command("bash", "-c", shell)
		session, err := gexec.Start(command, ginkgo.GinkgoWriter, ginkgo.GinkgoWriter)
		gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
		gomega.Eventually(session).WithTimeout(600 * time.Second).Should(gexec.Exit(0))
	} else {
		// Pipe through ctr import WITHOUT --all-platforms. Kind's built-in
		// "kind load docker-image" passes --all-platforms to ctr, which
		// fails for multi-arch images when only one platform's layers are
		// present locally (e.g. arm64-only pull on Apple Silicon).
		//
		// Only the current AP image is needed on the lifecycle workers. Other
		// suite services are pinned to the control-plane node by worker taints.
		for _, node := range nodes {
			shell := fmt.Sprintf(
				"docker save %s | docker exec -i %s ctr --namespace=k8s.io images import --digests --snapshotter=overlayfs -",
				image, node)
			command := exec.Command("bash", "-c", shell)
			session, err := gexec.Start(command, ginkgo.GinkgoWriter, ginkgo.GinkgoWriter)
			gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
			gomega.Eventually(session).WithTimeout(600 * time.Second).Should(gexec.Exit(0))
		}
	}
}

// configureE2ENodes keeps the ordinary suite on the control-plane and reserves
// two tainted workers for multi-replica lifecycle tests. This prevents a worker
// drain from also evicting Redis, Envoy, EPP, Prometheus, or the simulator.
func configureE2ENodes() {
	expectedNodes := []string{
		kindClusterName + "-control-plane",
		kindClusterName + "-worker",
		kindClusterName + "-worker2",
	}
	out, err := exec.Command("kind", "get", "nodes", "--name", kindClusterName).Output()
	gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
	actualNodes := strings.Fields(string(out))
	gomega.Expect(actualNodes).To(gomega.ConsistOf(expectedNodes),
		"existing Kind cluster uses an incompatible topology; recreate %q with three nodes", kindClusterName)

	controlPlane := kindClusterName + "-control-plane"
	command := exec.Command("kubectl", "--kubeconfig", kindKubeconfig,
		"patch", "node", controlPlane, "--type=merge", "-p", `{"spec":{"taints":[]}}`)
	session, err := gexec.Start(command, ginkgo.GinkgoWriter, ginkgo.GinkgoWriter)
	gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
	gomega.Eventually(session).WithTimeout(30 * time.Second).Should(gexec.Exit(0))

	for _, worker := range []string{kindClusterName + "-worker", kindClusterName + "-worker2"} {
		command = exec.Command("kubectl", "--kubeconfig", kindKubeconfig,
			"label", "node", worker, "e2e.llm-d.ai/processor=true", "--overwrite")
		session, err = gexec.Start(command, ginkgo.GinkgoWriter, ginkgo.GinkgoWriter)
		gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
		gomega.Eventually(session).WithTimeout(30 * time.Second).Should(gexec.Exit(0))

		command = exec.Command("kubectl", "--kubeconfig", kindKubeconfig,
			"taint", "node", worker, "e2e.llm-d.ai/processor=true:NoSchedule", "--overwrite")
		session, err = gexec.Start(command, ginkgo.GinkgoWriter, ginkgo.GinkgoWriter)
		gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
		gomega.Eventually(session).WithTimeout(30 * time.Second).Should(gexec.Exit(0))
	}

	assertSystemPodsOnControlPlane(controlPlane)
}

func assertSystemPodsOnControlPlane(controlPlane string) {
	command := exec.Command("kubectl", "--kubeconfig", kindKubeconfig,
		"get", "pods", "--all-namespaces", "-o", "json")
	out, err := command.Output()
	gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
	var pods struct {
		Items []struct {
			Metadata struct {
				Name string `json:"name"`
			} `json:"metadata"`
			Spec struct {
				NodeName string `json:"nodeName"`
			} `json:"spec"`
		} `json:"items"`
	}
	gomega.Expect(json.Unmarshal(out, &pods)).To(gomega.Succeed())
	for _, pod := range pods.Items {
		if strings.HasPrefix(pod.Metadata.Name, "coredns-") ||
			strings.HasPrefix(pod.Metadata.Name, "local-path-provisioner-") {
			gomega.Expect(pod.Spec.NodeName).To(gomega.Equal(controlPlane),
				"system pod %s must stay off lifecycle workers; recreate the Kind cluster", pod.Metadata.Name)
		}
	}
}

func setupK8sClient() {
	k8sCfg, err := config.GetConfigWithContext("kind-" + kindClusterName)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	gomega.ExpectWithOffset(1, k8sCfg).NotTo(gomega.BeNil())

	k8slog.SetLogger(ginkgo.GinkgoLogr)
}

// setupNameSpace sets up the specified namespace if it doesn't exist.
// Uses kubectl (not the Go API client) to ensure the same kubeconfig/context
// as all other manifest operations.
func setupNameSpace() {
	ginkgo.By("Creating namespace " + nsName + " (kubeconfig=" + kindKubeconfig + ")")
	command := exec.Command("kubectl", "--kubeconfig", kindKubeconfig,
		"create", "namespace", nsName)
	session, err := gexec.Start(command, ginkgo.GinkgoWriter, ginkgo.GinkgoWriter)
	gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
	gomega.Eventually(session).WithTimeout(30 * time.Second).Should(gexec.Exit())

	// Verify namespace actually exists.
	command = exec.Command("kubectl", "--kubeconfig", kindKubeconfig,
		"get", "namespace", nsName)
	session, err = gexec.Start(command, ginkgo.GinkgoWriter, ginkgo.GinkgoWriter)
	gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
	gomega.Eventually(session).WithTimeout(30 * time.Second).Should(gexec.Exit(0))
}

func applyManifests() {
	// All manifests are applied via kubectl to avoid scheme registration issues
	// with GAIE custom resources (InferencePool, CRDs).
	ginkgo.By("Applying InferencePool and router CRDs")
	for _, crd := range inferenceCRDs() {
		kubectlApplyFile(crd, nil)
	}

	ginkgo.By("Applying Redis manifest")
	kubectlApplyFile(redisManifest, map[string]string{"${REDIS_IMAGE}": redisImage})

	if !multiReplicaOnly {
		ginkgo.By("Applying PubSub emulator manifest")
		kubectlApplyFile(pubsubManifest, map[string]string{"${PUBSUB_IMAGE}": pubsubImage})

		ginkgo.By("Waiting for PubSub emulator deployment rollout")
		cmd := exec.Command("kubectl", "--kubeconfig", kindKubeconfig,
			"-n", nsName, "rollout", "status", "deployment/pubsub-emulator", "--timeout=180s")
		sess, err := gexec.Start(cmd, ginkgo.GinkgoWriter, ginkgo.GinkgoWriter)
		gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
		gomega.Eventually(sess).WithTimeout(210 * time.Second).Should(gexec.Exit(0))

		setupPubSubEmulatorTopicsAndSubscriptions()
	}

	ginkgo.By("Applying sim manifest")
	kubectlApplyFile(simManifest, nil)
	kubectlApplyFile(simDeployManifest, map[string]string{"${SIM_IMAGE}": simImage})

	// Deploy EPP without flow control initially so the cascade test
	// (which runs first) sees no primary metric.
	ginkgo.By("Applying EPP manifest (without flow control)")
	kubectlApplyFile(eppManifest, map[string]string{"${EPP_IMAGE}": eppImage})
	kubectlApplyFile(eppConfigNoFC, nil)

	ginkgo.By("Applying Prometheus manifest")
	kubectlApplyFile(prometheusManifest, nil)

	if !multiReplicaOnly {
		ginkgo.By("Applying Jaeger manifest")
		kubectlApplyFile(jaegerManifest, nil)
	}

	ginkgo.By("Applying Envoy manifest")
	kubectlApplyFile(envoyManifest, map[string]string{
		"${EPP_SVC}":               "epp-svc",
		"${ENVOY_ADMIN_NODE_PORT}": envoyAdminPort,
	})
	// Patch Envoy service to NodePort so test code can reach it for probe requests.
	kubectlPatchEnvoyNodePort()

	ginkgo.By("Installing llm-d-async helm releases")
	imageRepo, imageTag := splitImage(apImage)
	releases := []struct{ name, values string }{
		{"integration", helmValuesDir + "/integration.yaml"},
		{"multi-replica", helmValuesDir + "/multi-replica.yaml"},
		{"multi-replica-gates", helmValuesDir + "/multi-replica-gates.yaml"},
		{"multi-fairness", helmValuesDir + "/multi-fairness.yaml"},
		{"pubsub", helmValuesDir + "/pubsub.yaml"},
		{"saturation", helmValuesDir + "/saturation.yaml"},
		{"budget", helmValuesDir + "/budget.yaml"},
		{"redis-gate", helmValuesDir + "/redis-gate.yaml"},
		{"quota", helmValuesDir + "/quota.yaml"},
		{"composite", helmValuesDir + "/composite.yaml"},
		{"prometheus-query", helmValuesDir + "/prometheus-query.yaml"},
		{"endpoint-scrape", helmValuesDir + "/endpoint-scrape.yaml"},
		{"short-drain", helmValuesDir + "/short-drain.yaml"},
		{"multitenant", helmValuesDir + "/multitenant.yaml"},
		{"tier-priority", helmValuesDir + "/tier-priority.yaml"},
		{"mt-merge", helmValuesDir + "/mt-merge.yaml"},
		{"benchmark", helmValuesDir + "/benchmark.yaml"},
		{"benchmark-pool-gate", helmValuesDir + "/benchmark-pool-gate.yaml"},
		{"benchmark-pubsub", helmValuesDir + "/benchmark-pubsub.yaml"},
	}
	if multiReplicaOnly {
		releases = []struct{ name, values string }{
			{"multi-replica", helmValuesDir + "/multi-replica.yaml"},
			{"multi-replica-gates", helmValuesDir + "/multi-replica-gates.yaml"},
			{"multi-fairness", helmValuesDir + "/multi-fairness.yaml"},
			{"mt-merge", helmValuesDir + "/mt-merge.yaml"},
			{"saturation", helmValuesDir + "/saturation.yaml"},
		}
	} else if pubsubOnly {
		releases = []struct{ name, values string }{
			{"pubsub", helmValuesDir + "/pubsub.yaml"},
		}
	}
	for _, r := range releases {
		helmInstall(r.name, r.values, map[string]string{
			"ap.image.repository": imageRepo,
			"ap.image.tag":        imageTag,
		})
	}
	if !multiReplicaOnly && !pubsubOnly {
		oldRepo, oldTag := splitImage(oldAPImage)
		helmInstallChart("old-dispatcher", oldAPChart, oldTag, helmValuesDir+"/old-dispatcher.yaml", map[string]string{
			"ap.image.repository": oldRepo,
			"ap.image.tag":        oldTag,
		})
	}
}

// kubectlPatchEnvoyNodePort patches the Envoy service to NodePort so test code
// outside the cluster can reach it for probe requests.
func kubectlPatchEnvoyNodePort() {
	patch := fmt.Sprintf(`{"spec":{"type":"NodePort","ports":[{"name":"http-8081","port":8081,"targetPort":8081,"nodePort":%s}]}}`, envoyPort)
	command := exec.Command("kubectl", "--kubeconfig", kindKubeconfig,
		"-n", nsName, "patch", "service", "envoy",
		"--type=merge", "--patch", patch)
	session, err := gexec.Start(command, ginkgo.GinkgoWriter, ginkgo.GinkgoWriter)
	gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
	gomega.Eventually(session).WithTimeout(30 * time.Second).Should(gexec.Exit(0))
}

// kubectlApplyFile applies a YAML manifest via kubectl, optionally substituting
// template variables. Uses stdin to avoid temp files.
func kubectlApplyFile(path string, substitutions map[string]string) {
	kubectlApplyFileInNamespace(path, "", substitutions)
}

func kubectlApplyFileInNamespace(path, namespace string, substitutions map[string]string) {
	content, err := os.ReadFile(path)
	gomega.Expect(err).ShouldNot(gomega.HaveOccurred(), "reading manifest %s", path)

	yaml := string(content)
	yaml = strings.ReplaceAll(yaml, "${NAMESPACE}", nsName)
	for k, v := range substitutions {
		yaml = strings.ReplaceAll(yaml, k, v)
	}

	args := []string{"--kubeconfig", kindKubeconfig, "apply"}
	if namespace != "" {
		args = append(args, "-n", namespace)
	}
	args = append(args, "-f", "-")

	command := exec.Command("kubectl", args...)
	command.Stdin = strings.NewReader(yaml)
	session, err := gexec.Start(command, ginkgo.GinkgoWriter, ginkgo.GinkgoWriter)
	gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
	gomega.Eventually(session).WithTimeout(60 * time.Second).Should(gexec.Exit(0))
}

// splitImage splits a container image reference into repo and tag.
// Does not handle digest references (repo@sha256:...).
func splitImage(image string) (string, string) {
	if i := strings.LastIndex(image, ":"); i >= 0 {
		return image[:i], image[i+1:]
	}
	return image, "latest"
}

func helmInstall(releaseName, valuesFile string, sets map[string]string) {
	helmInstallChart(releaseName, chartPath, "", valuesFile, sets)
}

func helmInstallChart(releaseName, chart, version, valuesFile string, sets map[string]string) {
	args := []string{"upgrade", "--install", releaseName, chart}
	if version != "" {
		// Helm requires --version for the v-prefixed release chart tags (e.g. v0.10.0)
		// and ignores it when chart points to a local directory.
		args = append(args, "--version", version)
	}
	args = append(args, "-f", valuesFile, "-n", nsName, "--wait", "--timeout=120s")
	for k, v := range sets {
		args = append(args, "--set", k+"="+v)
	}
	command := exec.Command("helm", args...)
	command.Env = append(os.Environ(), "KUBECONFIG="+kindKubeconfig)
	session, err := gexec.Start(command, ginkgo.GinkgoWriter, ginkgo.GinkgoWriter)
	gomega.Expect(err).ShouldNot(gomega.HaveOccurred(), "helm install %s", releaseName)
	gomega.Eventually(session).WithTimeout(180 * time.Second).Should(gexec.Exit(0))
}

func setupClients() {
	promURL = "http://localhost:" + promPort
	simAdminURL = "http://localhost:" + simPort
	envoyURL = "http://localhost:" + envoyPort
	envoyAdminURL = "http://localhost:" + envoyAdminPort
	jaegerURL = "http://localhost:" + jaegerPort

	ginkgo.By("Creating Redis client on localhost:" + redisPort)
	rdb = redis.NewClient(&redis.Options{Addr: "localhost:" + redisPort})
	gomega.Eventually(func() error {
		return rdb.Ping(context.Background()).Err()
	}, 30*time.Second, 1*time.Second).Should(gomega.Succeed())

	if !multiReplicaOnly {
		ginkgo.By("Creating PubSub client on localhost:" + pubsubPort)
		var err error
		pubsubClient, err = pubsub.NewClient(context.Background(), pubsubProjectID)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
	}

	ginkgo.By("Waiting for Prometheus to be ready")
	gomega.Eventually(func(g gomega.Gomega) {
		statusCode, err := probeHTTPGet(promURL+"/-/ready", 3*time.Second)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(statusCode).To(gomega.Equal(http.StatusOK))
	}, 60*time.Second, 2*time.Second).Should(gomega.Succeed())

	ginkgo.By("Waiting for sim to be ready")
	gomega.Eventually(func(g gomega.Gomega) {
		statusCode, err := probeHTTPGet(simAdminURL+"/metrics", 3*time.Second)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(statusCode).To(gomega.Equal(http.StatusOK))
	}, 60*time.Second, 2*time.Second).Should(gomega.Succeed())

	if !multiReplicaOnly {
		ginkgo.By("Waiting for Jaeger to be ready")
		gomega.Eventually(func(g gomega.Gomega) {
			statusCode, err := probeHTTPGet(jaegerURL+"/", 3*time.Second)
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(statusCode).To(gomega.Equal(http.StatusOK))
		}, 60*time.Second, 2*time.Second).Should(gomega.Succeed())
	}

	ginkgo.By("Waiting for Envoy to be ready")
	gomega.Eventually(func(g gomega.Gomega) {
		statusCode, err := probeHTTPGet(envoyURL+"/v1/completions", 10*time.Second)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(statusCode).To(gomega.BeNumerically("<", 500))
	}, 60*time.Second, 2*time.Second).Should(gomega.Succeed())
}

// inferenceCRDs loads InferencePool from GAIE and the objective/model-rewrite
// CRDs from llm-d-router. Local checkouts override the corresponding downloads.
func inferenceCRDs() []string {
	paths := crdPaths("kubernetes-sigs/gateway-api-inference-extension", gaieVersion, gaieRoot,
		[]string{"inference.networking.k8s.io_inferencepools.yaml"})
	return append(paths, crdPaths("llm-d/llm-d-router", routerVersion, routerRoot,
		[]string{"llm-d.ai_inferenceobjectives.yaml", "llm-d.ai_inferencemodelrewrites.yaml"})...)
}

func crdPaths(repository, version, localRoot string, names []string) []string {
	base := filepath.Join(localRoot, "config", "crd", "bases")
	if localRoot == "" {
		base = filepath.Join(projectRoot(), ".cache", "crds", repository, version)
		gomega.Expect(os.MkdirAll(base, 0755)).To(gomega.Succeed())
	}
	paths := make([]string, len(names))
	for i, name := range names {
		paths[i] = filepath.Join(base, name)
		if localRoot != "" {
			continue
		}
		if _, err := os.Stat(paths[i]); err == nil && version != "main" {
			continue
		}

		ginkgo.By("Fetching CRD " + name + " from " + repository + " at " + version)
		url := fmt.Sprintf("https://raw.githubusercontent.com/%s/%s/config/crd/bases/%s", repository, version, name)
		resp, err := http.Get(url) //nolint:gosec
		gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
		gomega.Expect(resp.StatusCode).To(gomega.Equal(http.StatusOK),
			"failed to fetch CRD %s from %s at %s", name, repository, version)
		data, err := io.ReadAll(resp.Body)
		resp.Body.Close() //nolint:errcheck
		gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
		gomega.Expect(os.WriteFile(paths[i], data, 0644)).To(gomega.Succeed())
	}
	return paths
}

func projectRoot() string {
	_, filename, _, _ := runtime.Caller(0)
	return filepath.Join(filepath.Dir(filename), "..", "..")
}

// redeployEPPWithFlowControl re-applies the EPP manifest with flow control
// enabled, restarts the deployment, and waits for the new pod to be ready.
var redeployEPPOnce sync.Once

func redeployEPPWithFlowControl() {
	redeployEPPOnce.Do(doRedeployEPPWithFlowControl)
}

func doRedeployEPPWithFlowControl() {
	ginkgo.By("Redeploying EPP with flow control enabled")
	// Delete the existing ConfigMap first so kubectl apply detects the change.
	// Without this, kubectl apply sometimes reports "unchanged" when only the
	// embedded data string differs between multi-document YAML files.
	command := exec.Command("kubectl", "--kubeconfig", kindKubeconfig,
		"-n", nsName, "delete", "configmap", "epp-plugins-config", "--ignore-not-found")
	session, err := gexec.Start(command, ginkgo.GinkgoWriter, ginkgo.GinkgoWriter)
	gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
	gomega.Eventually(session).WithTimeout(30 * time.Second).Should(gexec.Exit(0))

	kubectlApplyFile(eppConfigFC, nil)

	// Rollout restart to pick up the new ConfigMap.
	command = exec.Command("kubectl", "--kubeconfig", kindKubeconfig,
		"-n", nsName, "rollout", "restart", "deployment/epp")
	session, err = gexec.Start(command, ginkgo.GinkgoWriter, ginkgo.GinkgoWriter)
	gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
	gomega.Eventually(session).WithTimeout(30 * time.Second).Should(gexec.Exit(0))

	// Wait for the rollout to complete.
	command = exec.Command("kubectl", "--kubeconfig", kindKubeconfig,
		"-n", nsName, "rollout", "status", "deployment/epp", "--timeout=120s")
	session, err = gexec.Start(command, ginkgo.GinkgoWriter, ginkgo.GinkgoWriter)
	gomega.Expect(err).ShouldNot(gomega.HaveOccurred())
	gomega.Eventually(session).WithTimeout(180 * time.Second).Should(gexec.Exit(0))

	// Restart all processor deployments so they get fresh connections to
	// Envoy/EPP. Without this, processors that poll during the EPP restart
	// window can get 404s from Envoy that are classified as non-retryable.
	processorDeployments := []string{
		"integration-llm-d-async",
		"multi-replica-llm-d-async",
		"multi-replica-gates-llm-d-async",
		"multi-fairness-llm-d-async",
		"pubsub-llm-d-async",
		"saturation-llm-d-async",
		"budget-llm-d-async",
		"redis-gate-llm-d-async",
		"quota-llm-d-async",
		"composite-llm-d-async",
		"prometheus-query-llm-d-async",
		"endpoint-scrape-llm-d-async",
		"short-drain-llm-d-async",
		"multitenant-llm-d-async",
		"tier-priority-llm-d-async",
		"mt-merge-llm-d-async",
		"benchmark-llm-d-async",
		"benchmark-pool-gate-llm-d-async",
		"benchmark-pubsub-llm-d-async",
	}
	if multiReplicaOnly {
		processorDeployments = []string{
			"multi-replica-llm-d-async",
			"multi-replica-gates-llm-d-async",
			"multi-fairness-llm-d-async",
			"mt-merge-llm-d-async",
			"saturation-llm-d-async",
		}
	} else if pubsubOnly {
		processorDeployments = []string{"pubsub-llm-d-async"}
	}
	for _, deploy := range processorDeployments {
		cmd := exec.Command("kubectl", "--kubeconfig", kindKubeconfig,
			"-n", nsName, "rollout", "restart", "deployment/"+deploy)
		s, e := gexec.Start(cmd, ginkgo.GinkgoWriter, ginkgo.GinkgoWriter)
		gomega.Expect(e).ShouldNot(gomega.HaveOccurred())
		gomega.Eventually(s).WithTimeout(30 * time.Second).Should(gexec.Exit(0))
	}
	for _, deploy := range processorDeployments {
		cmd := exec.Command("kubectl", "--kubeconfig", kindKubeconfig,
			"-n", nsName, "rollout", "status", "deployment/"+deploy, "--timeout=120s")
		s, e := gexec.Start(cmd, ginkgo.GinkgoWriter, ginkgo.GinkgoWriter)
		gomega.Expect(e).ShouldNot(gomega.HaveOccurred())
		gomega.Eventually(s).WithTimeout(180 * time.Second).Should(gexec.Exit(0))
	}

	// Wait for the full Envoy → EPP → sim pipeline to be healthy by
	// sending a real inference request and checking for a 200 response.
	gomega.Eventually(func() error {
		body := []byte(`{"model":"test-model","prompt":"probe"}`)
		req, err := http.NewRequest(http.MethodPost, envoyURL+"/v1/completions", bytes.NewReader(body))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return err
		}
		resp.Body.Close() //nolint:errcheck
		if resp.StatusCode != http.StatusOK {
			return fmt.Errorf("envoy returned %d, want 200", resp.StatusCode)
		}
		return nil
	}, 60*time.Second, 2*time.Second).Should(gomega.Succeed())
}

// Raise kubelet's containerLogMaxSize from the 10Mi default so llm-sim
// (--log-http logs every /metrics scrape at ~10Mi per 4m) does not rotate
// 0.log out from under kubectl logs assertions mid-suite.
const kindClusterConfig = `
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
kubeadmConfigPatches:
- |
  kind: KubeletConfiguration
  containerLogMaxSize: "200Mi"
nodes:
- role: control-plane
  extraPortMappings:
  - containerPort: 30480
    hostPort: ${REDIS_PORT}
    protocol: TCP
  - containerPort: 30485
    hostPort: ${PUBSUB_PORT}
    protocol: TCP
  - containerPort: 30491
    hostPort: ${PROM_PORT}
    protocol: TCP
  - containerPort: 30490
    hostPort: ${SIM_PORT}
    protocol: TCP
  - containerPort: 30492
    hostPort: ${ENVOY_PORT}
    protocol: TCP
  - containerPort: 30493
    hostPort: ${ENVOY_ADMIN_PORT}
    protocol: TCP
  - containerPort: 30494
    hostPort: ${JAEGER_PORT}
    protocol: TCP
- role: worker
  kubeadmConfigPatches:
  - |
    kind: JoinConfiguration
    nodeRegistration:
      kubeletExtraArgs:
        node-labels: "e2e.llm-d.ai/processor=true"
        register-with-taints: "e2e.llm-d.ai/processor=true:NoSchedule"
- role: worker
  kubeadmConfigPatches:
  - |
    kind: JoinConfiguration
    nodeRegistration:
      kubeletExtraArgs:
        node-labels: "e2e.llm-d.ai/processor=true"
        register-with-taints: "e2e.llm-d.ai/processor=true:NoSchedule"
`

func setupPubSubEmulatorTopicsAndSubscriptions() {
	ginkgo.By("Setting up PubSub emulator topics and subscriptions")
	ctx := context.Background()

	pairs := []struct {
		reqTopic string
		reqSub   string
		resTopic string
		resSub   string
	}{
		{
			reqTopic: fmt.Sprintf("projects/%s/topics/%s", pubsubProjectID, pubsubRequestTopic),
			reqSub:   fmt.Sprintf("projects/%s/subscriptions/%s", pubsubProjectID, pubsubRequestSub),
			resTopic: fmt.Sprintf("projects/%s/topics/%s", pubsubProjectID, pubsubResultTopic),
			resSub:   fmt.Sprintf("projects/%s/subscriptions/%s", pubsubProjectID, pubsubResultSub),
		},
		{
			reqTopic: fmt.Sprintf("projects/%s/topics/%s", pubsubProjectID, pubsubBenchRequestTopic),
			reqSub:   fmt.Sprintf("projects/%s/subscriptions/%s", pubsubProjectID, pubsubBenchRequestSub),
			resTopic: fmt.Sprintf("projects/%s/topics/%s", pubsubProjectID, pubsubBenchResultTopic),
			resSub:   fmt.Sprintf("projects/%s/subscriptions/%s", pubsubProjectID, pubsubBenchResultSub),
		},
	}

	var client *pubsub.Client
	gomega.Eventually(func() error {
		var err error
		client, err = pubsub.NewClient(ctx, pubsubProjectID)
		if err != nil {
			return err
		}
		for _, p := range pairs {
			_, err = client.TopicAdminClient.CreateTopic(ctx, &pubsubpb.Topic{Name: p.reqTopic})
			if err != nil && status.Code(err) != codes.AlreadyExists {
				_ = client.Close()
				return err
			}
		}
		return nil
	}, 120*time.Second, 2*time.Second).Should(gomega.Succeed())
	defer client.Close() //nolint:errcheck

	for _, p := range pairs {
		_, err := client.TopicAdminClient.CreateTopic(ctx, &pubsubpb.Topic{Name: p.resTopic})
		if err != nil && status.Code(err) != codes.AlreadyExists {
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
		}

		_, err = client.SubscriptionAdminClient.CreateSubscription(ctx, &pubsubpb.Subscription{
			Name:  p.reqSub,
			Topic: p.reqTopic,
		})
		if err != nil && status.Code(err) != codes.AlreadyExists {
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
		}

		_, err = client.SubscriptionAdminClient.CreateSubscription(ctx, &pubsubpb.Subscription{
			Name:  p.resSub,
			Topic: p.resTopic,
		})
		if err != nil && status.Code(err) != codes.AlreadyExists {
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
		}
	}
}
