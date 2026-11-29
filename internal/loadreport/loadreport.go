// Package loadreport validates the per-range load reports that tasks send
// with their heartbeats and routers send through LoadService.ReportLoad, so
// both RPCs apply exactly the same rules.
package loadreport

import (
	"fmt"
	"math"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/reliant-labs/forge/pkg/svcerr"

	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

const (
	// MinRanges and MaxRanges bound how many range loads one report may
	// carry: four times the job's current range count, within them.
	MinRanges = 1024
	MaxRanges = 100_000
)

// Validate checks a load report at the RPC boundary, before it is stored and
// fed to the balancer: a hostile or buggy reporter must not be able to poison
// the job's total load (non-finite or negative loads), bloat the stored
// report (too many ranges) or hand the balancer a nonsense window.
// rangeCount is the job's current range count, which sizes the range cap. A
// nil report is valid (a heartbeat may carry none); the returned errors are
// ready for svcerr.Wrap.
func Validate(load *sharedv1.LoadReport, rangeCount int) error {
	if load == nil {
		return nil
	}
	for _, w := range []struct {
		name string
		ts   *timestamppb.Timestamp
	}{{"window_start", load.GetWindowStart()}, {"window_end", load.GetWindowEnd()}} {
		if w.ts == nil {
			return svcerr.InvalidArgument("load: " + w.name + " is required")
		}
		if err := w.ts.CheckValid(); err != nil {
			return svcerr.InvalidArgument(fmt.Sprintf("load: %s is invalid: %v", w.name, err))
		}
	}
	if !load.GetWindowEnd().AsTime().After(load.GetWindowStart().AsTime()) {
		return svcerr.InvalidArgument("load: window_end must be after window_start")
	}
	limit := min(MaxRanges, max(MinRanges, 4*rangeCount))
	if n := len(load.GetRanges()); n > limit {
		return svcerr.InvalidArgument(fmt.Sprintf("load: %d ranges exceeds the limit of %d", n, limit))
	}
	for i, sl := range load.GetRanges() {
		switch {
		case math.IsNaN(sl.GetLoad()) || math.IsInf(sl.GetLoad(), 0) || sl.GetLoad() < 0:
			return svcerr.InvalidArgument(fmt.Sprintf("load: range %d: load must be a finite number >= 0", i))
		case sl.GetStart() >= sl.GetEnd():
			return svcerr.InvalidArgument(fmt.Sprintf("load: range %d: start must be below end", i))
		case sl.GetEnd() > keyspace.Size:
			return svcerr.InvalidArgument(fmt.Sprintf("load: range %d: end is beyond the key space (2^63)", i))
		}
	}
	return nil
}
