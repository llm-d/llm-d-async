# Upstream Dependency Version Tracking

The processor reads data produced by other projects: Prometheus series emitted
by the llm-d-router EPP and by vLLM, and CRDs installed from the Gateway API
Inference Extension. None of those names or schemas are owned here. This file
records what the processor depends on, so that a rename or removal upstream is
a tracked contract change rather than a dispatch outage found in production.

A renamed series does not fail loudly. The PromQL still parses, the query
returns no samples, and the gate that reads it closes or falls back. #477 and
#460 were both found that way, after the fact.

## Prometheus series

Queried by name from `pkg/async/inference/flowcontrol`. The names are declared
once in `upstream_metrics.go`; the gates that read them and the behavior of each
under a drained pool are documented in [Dispatch gates](dispatch-gates.md).

| Series | Owner | Read by | Verified against |
|---|---|---|---|
| `llm_d_epp_flow_control_pool_saturation` | llm-d-router | `prometheus-saturation` | llm-d-router v0.11.0 |
| `llm_d_epp_flow_control_queue_size` | llm-d-router | `prometheus-budget` source 0 | llm-d-router v0.11.0 |
| `llm_d_epp_per_endpoint_queue_size` | llm-d-router | `prometheus-budget` source 1 | llm-d-router v0.11.0 |
| `llm_d_epp_ready_endpoints` | llm-d-router | `prometheus-budget` sources 0 and 2, `inference-pool-ready` | llm-d-router v0.9.0 |
| `vllm:num_requests_running` | vLLM | `prometheus-budget` source 2 | vLLM v0.19.1 |

The vLLM version is the one the end-to-end deploy guide installs; the series
name predates it and no earlier floor has been established here.

`llm_d_epp_ready_endpoints` carries the earlier floor because it is recorded
before the EPP's early return on an empty pool, which the `prometheus-budget`
cascade relies on. The `llm_d_epp_*` names replaced
`inference_extension_*` and `inference_pool_*` in llm-d-router v0.11.0 (#477).

Two further series, `llm_d_epp_average_queue_size` and
`llm_d_epp_average_running_requests`, appear in a `prometheus-query` example in
[Dispatch gates](dispatch-gates.md) that operators are expected to copy. They
are not queried by this repository.

Series the processor itself emits are not listed here. They are owned by this
repository and covered by the deprecation policy in
[CONTRIBUTING](../CONTRIBUTING.md#versioning-and-compatibility).

### Stability

The `llm_d_epp_*` series are documented under the ALPHA heading in the router's
[metrics reference](https://github.com/llm-d/llm-d-router/blob/main/docs/metrics.md),
which also keeps a `Deprecated series` table of the renames that have already
happened. They are not listed in
`pkg/common/observability/semconv/registry/scheduler-metrics.yaml`, the file the
router marks as holding its Prometheus name and label contracts, so none of the
series above carry a stated compatibility guarantee.

## Platform versions

| Dependency | Pin | Pin type | Location |
|---|---|---|---|
| Gateway API Inference Extension CRDs | `v1.6.2` | tag | `GAIE_VERSION` in [End-to-end deploy](guides/e2e-deploy.md) |
| Gateway API | `v1.6.3` | tag | `GATEWAY_API_VERSION` in [End-to-end deploy](guides/e2e-deploy.md) |
| llm-d-router Helm chart | `v0` | major | `ROUTER_CHART_VERSION` in [End-to-end deploy](guides/e2e-deploy.md) |

`${LLM_D_REPO}/guides/env.sh` is the source of truth for these values;
`GAIE_VERSION` matches the inference-extension version the EPP image pins.

## Producer and processor

The compatibility of the producer libraries in this repository with the
processor binary is a separate contract, stated in
[Producer and processor compatibility](compatibility.md).
