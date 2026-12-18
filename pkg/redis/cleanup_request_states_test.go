package redis

import "testing"

func TestCleanupRequestStates_ReportsErrorsPerGeneration(t *testing.T) {
	s, rdb, ctx, cancel := setupTest(t)
	defer rdb.Close() // nolint:errcheck
	defer cancel()

	flow := &RedisSortedSetFlow{rdb: rdb}
	gens := []requestGeneration{{id: "a", token: "t"}, {id: "", token: "t"}, {id: "b", token: ""}}

	errs := flow.cleanupRequestStates(ctx, gens)
	for i, err := range errs {
		if err != nil {
			t.Fatalf("generation %d: unexpected error %v", i, err)
		}
	}

	s.Close()
	errs = flow.cleanupRequestStates(ctx, gens)
	if errs[0] == nil {
		t.Fatal("expected an error for a generation whose cleanup could not reach Redis")
	}
	if errs[1] != nil || errs[2] != nil {
		t.Fatalf("generations with nothing to clear must not report errors, got %v and %v", errs[1], errs[2])
	}
}
