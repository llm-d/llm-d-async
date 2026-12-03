package header

import (
	"maps"
	"testing"

	"github.com/llm-d/llm-d-async/api"
)

func TestSetObjective_StampsCurrentNameAndAlias(t *testing.T) {
	headers := map[string]string{"X-Gateway-Inference-Objective": "stale"}
	SetObjective(headers, "batch")
	want := map[string]string{api.ObjectiveHeader: "batch", ObjectiveAlias: "batch"}
	if !maps.Equal(headers, want) {
		t.Fatalf("headers = %v, want %v", headers, want)
	}
}

func TestApplyCaller_MirrorsAnObjectiveSentUnderOneName(t *testing.T) {
	stamped := func() map[string]string {
		h := map[string]string{"Content-Type": "application/json"}
		SetObjective(h, "queue")
		return h
	}
	tests := []struct {
		name   string
		caller map[string]string
		want   map[string]string
	}{
		{
			name:   "no caller objective keeps the stamped one",
			caller: map[string]string{"X-Trace": "t"},
			want: map[string]string{
				"Content-Type": "application/json", "X-Trace": "t",
				api.ObjectiveHeader: "queue", ObjectiveAlias: "queue",
			},
		},
		{
			name:   "alias only is mirrored onto the current name",
			caller: map[string]string{"X-Gateway-Inference-Objective": "caller"},
			want: map[string]string{
				"Content-Type":                  "application/json",
				"X-Gateway-Inference-Objective": "caller",
				api.ObjectiveHeader:             "caller",
			},
		},
		{
			name:   "current name only is mirrored onto the alias",
			caller: map[string]string{"X-LLM-D-Inference-Objective": "caller"},
			want: map[string]string{
				"Content-Type":                "application/json",
				"X-LLM-D-Inference-Objective": "caller",
				ObjectiveAlias:                "caller",
			},
		},
		{
			name: "both names are kept as sent",
			caller: map[string]string{
				api.ObjectiveHeader: "current",
				ObjectiveAlias:      "alias",
			},
			want: map[string]string{
				"Content-Type":      "application/json",
				api.ObjectiveHeader: "current",
				ObjectiveAlias:      "alias",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			headers := stamped()
			ApplyCaller(headers, tt.caller)
			if !maps.Equal(headers, tt.want) {
				t.Fatalf("headers = %v, want %v", headers, tt.want)
			}
		})
	}
}
