package redis

import (
	"testing"
	"time"
)

func TestRequestTimes_Needed(t *testing.T) {
	type outcome struct {
		d      time.Duration
		missed bool
		times  int
	}
	tests := []struct {
		name     string
		recorded []outcome
		want     time.Duration
	}{
		{
			name: "zero_before_the_first_sample",
			want: 0,
		},
		{
			name:     "longest_completion_plus_a_quarter",
			recorded: []outcome{{2 * time.Second, false, 1}, {4 * time.Second, false, 1}, {time.Second, false, 1}},
			want:     5 * time.Second,
		},
		{
			name:     "as_many_misses_as_completions_change_nothing",
			recorded: []outcome{{4 * time.Second, false, 2}, {30 * time.Second, true, 2}},
			want:     5 * time.Second,
		},
		{
			name:     "more_misses_than_completions_double_the_most_time_left",
			recorded: []outcome{{2 * time.Second, false, 1}, {3 * time.Second, true, 1}, {3500 * time.Millisecond, true, 1}},
			want:     7 * time.Second,
		},
		{
			name:     "misses_do_not_lower_the_time_completions_took",
			recorded: []outcome{{8 * time.Second, false, 1}, {time.Second, true, 2}},
			want:     10 * time.Second,
		},
		{
			name:     "the_last_128_samples_count",
			recorded: []outcome{{60 * time.Second, false, 1}, {2 * time.Second, false, 127}},
			want:     75 * time.Second,
		},
		{
			name:     "a_sample_before_the_last_128_is_forgotten",
			recorded: []outcome{{60 * time.Second, false, 1}, {2 * time.Second, false, 128}},
			want:     2500 * time.Millisecond,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var times requestTimes
			for _, o := range tt.recorded {
				for range o.times {
					times.record(o.d, o.missed)
				}
			}
			if got := times.needed(); got != tt.want {
				t.Errorf("needed() = %v, want %v", got, tt.want)
			}
		})
	}
}
