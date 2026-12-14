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

package metrics

import (
	"encoding/json"
	"os"
	"strings"
	"testing"
)

func TestSharedStateDashboardQueriesDeduplicateReplicas(t *testing.T) {
	data, err := os.ReadFile("../../charts/llm-d-async/dashboards/llm-d-async.json")
	if err != nil {
		t.Fatal(err)
	}

	var dashboard any
	if err := json.Unmarshal(data, &dashboard); err != nil {
		t.Fatalf("parse dashboard: %v", err)
	}

	var expressions []string
	collectExpressions(dashboard, &expressions)

	deadlineQueries := 0
	backlogQueries := 0
	for _, expression := range expressions {
		if strings.Contains(expression, "llm_d_async_") &&
			!strings.Contains(expression, `llm_d_async_instance=~"$instance"`) {
			t.Errorf("Async Processor dashboard query must expose the release selector: %s", expression)
		}
		if strings.Contains(expression, "llm_d_async_async_deadline_proximity_millis_bucket") {
			deadlineQueries++
			if !strings.Contains(expression, "max by (le, queue_id, queue_name, pool_name)") {
				t.Errorf("deadline snapshot query must deduplicate replicas with max: %s", expression)
			}
			if strings.Contains(expression, "sum by") {
				t.Errorf("deadline snapshot query must not sum replicas: %s", expression)
			}
		}

		if strings.Contains(expression, "llm_d_async_async_broker_backlog{") {
			backlogQueries++
			if !strings.Contains(expression, "max by (queue_id, queue_name, pool_name)") {
				t.Errorf("broker backlog query must deduplicate replicas with max: %s", expression)
			}
			if !strings.Contains(expression, "llm_d_async_async_broker_backlog_source_available") {
				t.Errorf("broker backlog query must exclude unavailable observations: %s", expression)
			}
			if strings.Contains(expression, "sum by") {
				t.Errorf("broker backlog query must not sum replicas: %s", expression)
			}
		}
	}

	if deadlineQueries != 4 {
		t.Fatalf("deadline snapshot queries = %d, want 4", deadlineQueries)
	}
	if backlogQueries != 1 {
		t.Fatalf("broker backlog queries = %d, want 1", backlogQueries)
	}
}

func collectExpressions(value any, expressions *[]string) {
	switch value := value.(type) {
	case map[string]any:
		for key, child := range value {
			if key == "expr" {
				if expression, ok := child.(string); ok {
					*expressions = append(*expressions, expression)
				}
				continue
			}
			collectExpressions(child, expressions)
		}
	case []any:
		for _, child := range value {
			collectExpressions(child, expressions)
		}
	}
}
