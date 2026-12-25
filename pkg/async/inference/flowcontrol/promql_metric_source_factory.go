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

import (
	"fmt"
	"sort"
	"strconv"
	"strings"

	promapi "github.com/prometheus/client_golang/api"
)

// NewSaturationPromQLSourceFromConfig builds a PromQLMetricSource for the saturation use case.
// It returns a budget value (1 - saturation) by constructing a PromQL query of the form
// "1 - max(llm_d_epp_flow_control_pool_saturation{...,stage="effective"})", filtered by the
// "pool" param (required). EPP records per-stage prefill and decode series beside the effective
// one, and each EPP replica reports its own, so max reduces them to the most saturated report.
func NewSaturationPromQLSourceFromConfig(promConfig promapi.Config, params map[string]any) (*PromQLMetricSource, error) {
	inferencePool := paramString(params, "pool", "")
	if inferencePool == "" {
		return nil, fmt.Errorf("inference pool name is required for saturation PromQL")
	}

	namespace := paramString(params, "namespace", "")
	labels := map[string]string{"inference_pool": inferencePool, "stage": "effective"}
	if namespace != "" {
		labels["namespace"] = namespace
	}

	metric := buildPromQL("llm_d_epp_flow_control_pool_saturation", labels)
	queryExpr := requireSingleNamespace("1 - max("+metric+")", namespace, metric)
	return NewPromQLMetricSource(promConfig, queryExpr)
}

// NewPromQLMetricSourceFromLabels constructs a PromQL instant vector selector from a metric
// name and label matchers, and returns a PromQLMetricSource for it.
func NewPromQLMetricSourceFromLabels(promConfig promapi.Config, metricName string, labels map[string]string) (*PromQLMetricSource, error) {
	queryExpr := buildPromQL(metricName, labels)
	return NewPromQLMetricSource(promConfig, queryExpr)
}

// NewFlowControlQueueSizePromQL builds a PromQLMetricSource that returns the EPP queue depth
// as a dispatch budget D = 1 − (queue_size / (ready_pods × maxConcurrency)), where queue_size is
// llm_d_epp_flow_control_queue_size and max_SYS = ready_pods × maxConcurrency is
// computed dynamically from the llm_d_epp_ready_endpoints metric.
// EPP replicas each report the pool's endpoint count, so max reduces those reports
// to one pool capacity before joining with the total queue size.
// inferencePool and maxConcurrency are required.
func NewFlowControlQueueSizePromQL(promConfig promapi.Config, inferencePool string, maxConcurrency float64, namespace string) (*PromQLMetricSource, error) {
	if inferencePool == "" {
		return nil, fmt.Errorf("inference pool name is required for flow control queue size PromQL")
	}
	if maxConcurrency <= 0 {
		return nil, fmt.Errorf("maxConcurrency must be positive, got %g", maxConcurrency)
	}
	queueLabels := map[string]string{"inference_pool": inferencePool}
	podsLabels := map[string]string{"name": inferencePool}
	if namespace != "" {
		queueLabels["namespace"] = namespace
		podsLabels["namespace"] = namespace
	}
	queueMetric := buildPromQL("llm_d_epp_flow_control_queue_size", queueLabels)
	podsMetric := buildPromQL("llm_d_epp_ready_endpoints", podsLabels)
	query := fmt.Sprintf(
		`1 - (sum by(inference_pool)(%s) / on() (max(%s) * %g))`,
		queueMetric,
		podsMetric,
		maxConcurrency,
	)
	query = requireSingleNamespace(query, namespace, queueMetric, podsMetric)
	source, err := NewPromQLMetricSource(promConfig, query)
	if err != nil {
		return nil, fmt.Errorf("failed to create Prometheus metric source: %w", err)
	}
	return source, nil
}

// NewPoolQueueSizePromQL builds a PromQLMetricSource that returns the model server queue depth
// EPP reports per pod as a dispatch budget D = 1 − (mean per-pod queue depth / maxConcurrency).
//
// llm_d_epp_flow_control_queue_size is only recorded when EPP runs the flow control
// plugin, which the llm-d router does not enable. llm_d_epp_per_endpoint_queue_size is part of
// EPP's base metric set, so this source resolves on a stock install.
//
// Averaging over pods is what makes max_SYS = ready_pods × maxConcurrency reduce to
// maxConcurrency, so this needs no llm_d_epp_ready_endpoints join. That matters for more than
// brevity: EPP's metrics refresh returns early when the pool has no pods, freezing
// llm_d_epp_ready_endpoints (and llm_d_epp_average_queue_size, which is why that metric is
// not used here) at their last values. A drained pool would then read as idle capacity.
// llm_d_epp_per_endpoint_queue_size is emitted by a scrape-time collector instead, so it simply
// stops reporting — the query yields no samples and the cascade moves on rather than opening
// the gate onto a pool with nothing behind it.
//
// avg is sum/count over the per-pod series, so the result does not change when several EPP
// replicas each report the same pods. EPP labels its llm_d_epp_* pool series with "name", not
// "inference_pool" (the same label llm_d_epp_ready_endpoints uses above).
// inferencePool and maxConcurrency are required.
func NewPoolQueueSizePromQL(promConfig promapi.Config, inferencePool string, maxConcurrency float64, namespace string) (*PromQLMetricSource, error) {
	if inferencePool == "" {
		return nil, fmt.Errorf("inference pool name is required for pool queue size PromQL")
	}
	if maxConcurrency <= 0 {
		return nil, fmt.Errorf("maxConcurrency must be positive, got %g", maxConcurrency)
	}
	queueLabels := map[string]string{"name": inferencePool}
	if namespace != "" {
		queueLabels["namespace"] = namespace
	}
	queueMetric := buildPromQL("llm_d_epp_per_endpoint_queue_size", queueLabels)
	query := fmt.Sprintf(
		`1 - (avg by(name)(%s) / %g)`,
		queueMetric,
		maxConcurrency,
	)
	query = requireSingleNamespace(query, namespace, queueMetric)
	source, err := NewPromQLMetricSource(promConfig, query)
	if err != nil {
		return nil, fmt.Errorf("failed to create Prometheus metric source: %w", err)
	}
	return source, nil
}

// NewVLLMSaturationPromQL builds a PromQLMetricSource that estimates inference pool saturation
// from vLLM and pool metrics, returning D = 1 − (running_requests / (ready_pods × maxConcurrency)).
// This serves as a fallback when EPP flow control metrics are unavailable.
// max reduces the endpoint counts reported by EPP replicas to one pool capacity.
// inferencePool and maxConcurrency are required.
func NewVLLMSaturationPromQL(promConfig promapi.Config, inferencePool string, maxConcurrency float64, namespace string) (*PromQLMetricSource, error) {
	if inferencePool == "" {
		return nil, fmt.Errorf("inference pool name is required for vLLM saturation PromQL")
	}
	if maxConcurrency <= 0 {
		return nil, fmt.Errorf("maxConcurrency must be positive, got %g", maxConcurrency)
	}
	vllmLabels := map[string]string{"inference_pool": inferencePool}
	podsLabels := map[string]string{"name": inferencePool}
	if namespace != "" {
		vllmLabels["namespace"] = namespace
		podsLabels["namespace"] = namespace
	}
	vllmMetric := buildPromQL("vllm:num_requests_running", vllmLabels)
	podsMetric := buildPromQL("llm_d_epp_ready_endpoints", podsLabels)
	query := fmt.Sprintf(
		`1 - (sum(%s) / on() (max(%s) * %g))`,
		vllmMetric,
		podsMetric,
		maxConcurrency,
	)
	query = requireSingleNamespace(query, namespace, vllmMetric, podsMetric)
	source, err := NewPromQLMetricSource(promConfig, query)
	if err != nil {
		return nil, fmt.Errorf("failed to create Prometheus metric source: %w", err)
	}
	return source, nil
}

// An unscoped pool name must identify one namespace across the source's metrics.
// Otherwise return no samples so the cascade can try the next source or fallback,
// rather than combine load and capacity from different pools.
func requireSingleNamespace(query, namespace string, metrics ...string) string {
	if namespace != "" {
		return query
	}
	namespaces := make([]string, 0, len(metrics))
	for _, metric := range metrics {
		namespaces = append(namespaces, "count by(namespace)("+metric+")")
	}
	return fmt.Sprintf("(%s) and on() (count(%s) == 1)", query, strings.Join(namespaces, " or "))
}

// buildPromQL constructs a PromQL instant vector selector from a metric name and label matchers.
func buildPromQL(metricName string, labels map[string]string) string {
	if len(labels) == 0 {
		return metricName
	}

	// Sort keys for deterministic output
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	parts := make([]string, 0, len(labels))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf(`%s=%s`, k, strconv.Quote(labels[k])))
	}
	return fmt.Sprintf(`%s{%s}`, metricName, strings.Join(parts, ","))
}
