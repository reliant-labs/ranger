// Package loadreport validates the per-range load reports that tasks send
// with their heartbeats and routers send through LoadService.ReportLoad, so
// both RPCs apply exactly the same rules.
package loadreport

import (
	"fmt"
	"math"
	"time"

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

	// MinWindow is the shortest window a report may cover. The smallest
	// legitimate window is one report interval, and the interval the server
	// announces (heartbeat_interval, 5s by default, never below hundreds of
	// milliseconds in any sane deployment) is far above this: a client's own
	// 20ms loop floor exists only to stop a spin, and a window that short
	// carries no usable signal. Rejecting anything under 100ms blocks
	// "window spam", a reporter stacking a row per call with tiny
	// non-overlapping forward windows, while leaving every real cadence (and
	// a Flush shortly after a scheduled report, whose window the client
	// carries into the next one) untouched.
	MinWindow = 100 * time.Millisecond

	// MaxFutureSkew is how far ahead of the server's clock a report's
	// window_end may be, matching the heartbeat's started_at allowance. A
	// window ending far in the future would sort after, and so outlive and
	// displace, every honest report of its reporter.
	MaxFutureSkew = 5 * time.Minute
)

// Validate checks a load report at the RPC boundary, before it is stored and
// fed to the balancer: a hostile or buggy reporter must not be able to poison
// the job's total load (non-finite or negative loads), bloat the stored
// report (too many ranges) or hand the balancer a nonsense window.
// rangeCount is the job's current range count, which sizes the range cap; now
// is the server's clock, which window_end is checked against. A nil report is
// valid (a heartbeat may carry none); the returned errors are ready for
// svcerr.Wrap.
func Validate(load *sharedv1.LoadReport, rangeCount int, now time.Time) error {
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
	if d := load.GetWindowEnd().AsTime().Sub(load.GetWindowStart().AsTime()); d < MinWindow {
		return svcerr.InvalidArgument(fmt.Sprintf("load: window is %v long; it must cover at least %v", d, MinWindow))
	}
	if load.GetWindowEnd().AsTime().After(now.Add(MaxFutureSkew)) {
		return svcerr.InvalidArgument(fmt.Sprintf("load: window_end is more than %v in the future; check the reporter's clock", MaxFutureSkew))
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
