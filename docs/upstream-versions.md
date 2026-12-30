# Upstream dependency versions

| Dependency | Current Pin | Pin Type | File Location | Upstream Repo |
|---|---|---|---|---|
| Gateway API Inference Extension (GAIE) Go module | `v1.6.2` | tag ([#558](https://github.com/llm-d/llm-d-async/pull/558)) | [go.mod](../go.mod) | [kubernetes-sigs/gateway-api-inference-extension](https://github.com/kubernetes-sigs/gateway-api-inference-extension) |
| GAIE InferencePool CRDs used by end-to-end tests | `v1.6.2` | tag (`GAIE_VERSION` default) | [E2E suite](../test/e2e/e2e_suite_test.go) | [GAIE releases](https://github.com/kubernetes-sigs/gateway-api-inference-extension/releases) |
| llm-d-router endpoint picker and router CRDs used by end-to-end tests | `v1.1.0` | tag (`EPP_IMAGE` and `ROUTER_VERSION` defaults) | [E2E suite](../test/e2e/e2e_suite_test.go) | [llm-d/llm-d-router](https://github.com/llm-d/llm-d-router) |

The Go module is a build dependency. Processor `v0.11.0` and `v1.0.0` pin GAIE `v1.2.1`. Processor `v1.1.0` pins GAIE `v1.6.2`. For a deployment, select the GAIE CRDs expected by the router image and take router-owned CRDs from the matching router release. The E2E defaults exercise router `v1.1.0` with the `llm-d.ai/v1` configuration.

## Router compatibility for the processor

Router release tags **v0.9.0, v0.10.0, v0.11.0, v1.0.0 and v1.1.0** expose the metrics and routing headers below. The queue duration header and the `stage` label on `llm_d_epp_flow_control_pool_saturation` are available from v0.11.0. The E2E suite pins the endpoint picker and router CRDs to v1.1.0 by default. It does not certify every released processor/router pairing.

| Processor feature | Contract to check on the target router |
|---|---|
| Pool readiness gate | `inference-pool-ready` first shipped in processor v1.1.0. Verify that the router reports `llm_d_epp_ready_endpoints{name="…"}` and that the count reaches zero when the pool drains. |
| Budget gates | `prometheus-budget` uses `llm_d_epp_ready_endpoints{name="…"}` for source 0 (flow-control queue sizing) and source 2 (vLLM saturation). Source 1 reads `llm_d_epp_per_endpoint_queue_size{name="…"}` directly. Check the pool and namespace used by your [gate configuration](dispatch-gates.md). |
| Flow-control gates | With flow control enabled, `llm_d_epp_flow_control_queue_size` and `llm_d_epp_flow_control_pool_saturation` use the `inference_pool` label. For processor builds with [#646](https://github.com/llm-d/llm-d-async/pull/646), `prometheus-saturation` also requires the `stage="effective"` label (router v0.11.0+). On router v0.9.0 and v0.10.0 its query returns no samples and the gate uses `fallback` (default `0.0`, fail open; set `fallback` to `1.0` to fail closed). Verify the configured PromQL returns data in the target cluster. |
| Request routing and drops | The processor uses `x-llm-d-inference-fairness-id` and `x-llm-d-inference-objective`. In releases through v1.1.0, `random-robin` and `tier-priority` stamp queue-level `inference_objective` as `x-gateway-inference-objective`. Builds that include [#613](https://github.com/llm-d/llm-d-async/pull/613) stamp it as `x-llm-d-inference-objective`. The `tier-priority` policy can set a lane objective header with `objective_header`. Router flow control reports a drop in the response header `x-llm-d-request-dropped-reason`. |
| Response feedback | For processor builds with [#651](https://github.com/llm-d/llm-d-async/pull/651), the [`response-feedback` pool gate](response-feedback.md) reads `x-llm-d-flow-queue-duration-ms` (router v0.11.0+), `x-llm-d-request-dropped-reason` and `Retry-After`. Check the [queue duration header](../api/inference_client.go) with router flow control enabled. |

The [v0.9.0 readiness publisher](https://github.com/llm-d/llm-d-router/blob/v0.9.0/pkg/epp/datalayer/logger/logger.go#L111-L118) records the endpoint count before returning on an empty pool. See the [router metric definitions](https://github.com/llm-d/llm-d-router/blob/v1.0.0/pkg/epp/metrics/llm_d_router_metrics.go), [request header aliases](https://github.com/llm-d/llm-d-router/blob/v1.0.0/pkg/epp/metadata/consts.go), [processor request headers](../api/api.go) and [drop response header](../api/inference_error.go). Check these contracts before following the [upgrade procedure](upgrading.md).
