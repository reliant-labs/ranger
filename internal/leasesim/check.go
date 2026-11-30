package leasesim

import (
	"fmt"
	"slices"
	"strings"

	"github.com/reliant-labs/ranger/pkg/keyspace"
)

// checkSafety is the invariant: no key is owned (lease.Serves true) by more
// than max_replicas processes at this instant. Ownership only turns true at
// an event (a grant arrives, an assignment is installed) and only turns false
// by the passage of time, so the simulation checks after every event that set
// the dirty flag. Ownership is constant between the boundaries of the
// installed assignments' ranges, so one key per boundary covers the key
// space.
func (s *sim) checkSafety() {
	var starts []uint64
	var cand []*proc
	for _, p := range s.procs {
		if !p.alive || p.installed == nil || p.grant == nil || !p.grant.Valid(p.mono(s.now)) {
			continue
		}
		cand = append(cand, p)
		for _, r := range p.installed.Ranges {
			starts = append(starts, r.Start)
		}
	}
	if len(cand) <= s.maxRep {
		return
	}
	slices.Sort(starts)
	starts = slices.Compact(starts)
	for _, st := range starts {
		k := keyspace.Key(st)
		var owners []*proc
		for _, p := range cand {
			if p.owns(s.now, k) {
				owners = append(owners, p)
			}
		}
		if len(owners) > s.maxRep {
			var b strings.Builder
			fmt.Fprintf(&b, "key %#x is owned by %d processes, max_replicas is %d\n", st, len(owners), s.maxRep)
			for _, p := range owners {
				fmt.Fprintf(&b, "  %s\n", p.describe(s.now))
				fmt.Fprintf(&b, "    assignment %s\n", showAssignment(p.installed))
			}
			if a := s.db.latestAssignment(); a != nil {
				fmt.Fprintf(&b, "  latest published %s\n", showAssignment(a))
			}
			for i, r := range s.db.rows {
				if r != nil {
					fmt.Fprintf(&b, "  row t%d: %s\n", i, r.describe(s.now))
				}
			}
			s.failf("safety", "%s", b.String())
			return
		}
	}
}
