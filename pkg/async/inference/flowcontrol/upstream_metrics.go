/*
Copyright 2026 The llm-d Authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package flowcontrol

// Prometheus series this package queries by name. The names belong to
// llm-d-router and vLLM, so a rename upstream silently empties the query and
// closes the gate that reads it. docs/upstream-metrics.md records which gate
// reads each one and the versions they are verified against.
const (
	// Emitted by the EPP saturation detectors.
	metricPoolSaturation = "llm_d_epp_flow_control_pool_saturation"
	// Recorded only when the EPP runs the flow control plugin.
	metricFlowControlQueueSize = "llm_d_epp_flow_control_queue_size"
	// Part of the EPP base metric set, so it resolves on a stock install.
	metricPerEndpointQueueSize = "llm_d_epp_per_endpoint_queue_size"
	metricReadyEndpoints       = "llm_d_epp_ready_endpoints"
	metricVLLMRunningRequests  = "vllm:num_requests_running"
)
