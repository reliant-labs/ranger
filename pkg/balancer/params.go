package balancer

import (
	"fmt"
	"sort"
	"strings"
)

// CheckParams returns an error naming any key of p that is not in known.
// Factories call it first so a typo'd parameter fails at UpdateJob time
// instead of being silently ignored.
func CheckParams(balancer string, p Params, known ...string) error {
	ok := make(map[string]struct{}, len(known))
	for _, k := range known {
		ok[k] = struct{}{}
	}
	var bad []string
	for k := range p {
		if _, found := ok[k]; !found {
			bad = append(bad, k)
		}
	}
	if len(bad) == 0 {
		return nil
	}
	sort.Strings(bad)
	sort.Strings(known)
	return fmt.Errorf("balancer %q: unknown param(s) %s (known: %s)", balancer, strings.Join(bad, ", "), strings.Join(known, ", "))
}
