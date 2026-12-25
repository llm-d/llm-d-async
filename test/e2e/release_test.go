package e2e

import "testing"

func TestNewestRelease(t *testing.T) {
	for _, tc := range []struct {
		name string
		refs []string
		want string
	}{
		{"numeric order", []string{"refs/tags/v0.9.1", "refs/tags/v0.10.0", "refs/tags/v1.0.0", "refs/tags/v1.1.0"}, "v1.1.0"},
		{"pre-releases skipped", []string{"refs/tags/v1.0.0", "refs/tags/v1.1.0-rc.1", "refs/tags/v0.7.0-RC3"}, "v1.0.0"},
		{"ls-remote output", []string{"f4b9322", "refs/tags/v1.1.0", "b9c83e0", "refs/tags/v1.0.0", "refs/heads/main", "refs/tags/v0"}, "v1.1.0"},
		{"none", []string{"refs/tags/v0", "refs/tags/v1.0.0-rc.1", "refs/heads/main"}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := newestRelease(tc.refs)
			if got != tc.want || ok != (tc.want != "") {
				t.Fatalf("newestRelease(%q) = %q, %v; want %q", tc.refs, got, ok, tc.want)
			}
		})
	}
}
