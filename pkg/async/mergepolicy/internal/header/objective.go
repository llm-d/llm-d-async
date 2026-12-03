package header

import (
	"strings"

	"github.com/llm-d/llm-d-async/api"
)

// ObjectiveAlias is the deprecated name of api.ObjectiveHeader. Routers older
// than llm-d-router v0.10.0 read only this name; newer ones prefer
// api.ObjectiveHeader and read the alias only when the current name is empty.
const ObjectiveAlias = "x-gateway-inference-objective"

// SetObjective stamps objective under both api.ObjectiveHeader and
// ObjectiveAlias, so every router version resolves the same objective.
func SetObjective(headers map[string]string, objective string) {
	Set(headers, api.ObjectiveHeader, objective)
	Set(headers, ObjectiveAlias, objective)
}

// ApplyCaller copies the caller's headers over the stamped defaults in any
// casing. A caller that sends the objective under only one of its two names
// gets that value under the other name too; otherwise the default still
// stamped under the other name would win on routers that read it, so the
// caller's override would hold on some router versions and not others. A
// caller that sends both names keeps both as sent.
func ApplyCaller(headers, caller map[string]string) {
	for k, v := range caller {
		Set(headers, k, v)
	}
	currentKey, current := lookup(caller, api.ObjectiveHeader)
	aliasKey, alias := lookup(caller, ObjectiveAlias)
	switch {
	case currentKey != "" && aliasKey == "":
		Set(headers, ObjectiveAlias, current)
	case aliasKey != "" && currentKey == "":
		Set(headers, api.ObjectiveHeader, alias)
	}
}

// lookup returns the key naming name in any casing and its value, or "" when
// headers has no such key.
func lookup(headers map[string]string, name string) (string, string) {
	for k, v := range headers {
		if strings.EqualFold(k, name) {
			return k, v
		}
	}
	return "", ""
}
