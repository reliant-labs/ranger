package routing

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	mrand "math/rand/v2"
	"os"
	"time"

	connect "connectrpc.com/connect/v2"

	loadv1 "github.com/reliant-labs/ranger/gen/services/load/v1"
	"github.com/reliant-labs/ranger/pkg/internal/loadcount"
	"github.com/reliant-labs/ranger/pkg/internal/rangerconn"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

const (
	// DefaultReportInterval is how often a Router reports load until the
	// server announces an interval.
	DefaultReportInterval = 5 * time.Second

	// minReportInterval floors the interval, so a pathologically short one
	// (configured or announced) cannot make the loop spin. It is the
	// shortest window the server accepts: a shorter interval would only
	// produce windows that are carried on.
	minReportInterval = loadcount.MinWindow
	// minReportTimeout and maxReportTimeout bound the per-call deadline of
	// one report: the report interval, within them.
	minReportTimeout = 200 * time.Millisecond
	maxReportTimeout = 10 * time.Second
	// closeFlushTimeout bounds the final report Close sends.
	closeFlushTimeout = 2 * time.Second

	// maxReporterIDLen is the server's limit on Config.ReporterID.
	maxReporterIDLen = 253
	// warnEvery thins the log of a report that keeps failing: the first
	// failure and every warnEvery-th after it.
	warnEvery = 12
	// permissionHint explains the usual cause of a PermissionDenied report:
	// a routing-role key (enough to route, and what record_load routes
	// carry) cannot report load.
	permissionHint = "ReportLoad needs a proxy- or admin-role key scoped to this job; use a proxy key or set record_load: false on the routes"
)

// loadReporter is a Router's load accounting and reporting. It exists only
// when Config.ReportLoad is set.
type loadReporter struct {
	conn        *rangerconn.Conn
	reporterID  string
	incarnation string
	fixed       time.Duration // Config.ReportInterval; 0 follows the server
	tracker     *loadcount.Tracker
	// sem has capacity 1: it serializes reports (the loop, FlushLoad, Close)
	// so a window is never sent twice or out of order.
	sem chan struct{}
}

func newLoadReporter(cfg Config) (*loadReporter, error) {
	id := cfg.ReporterID
	if id == "" {
		h, err := os.Hostname()
		if err != nil || h == "" {
			h = "router"
		}
		id = h
	}
	switch {
	case len(id) > maxReporterIDLen:
		return nil, fmt.Errorf("routing: Config.ReporterID is longer than %d bytes", maxReporterIDLen)
	case cfg.ReportInterval < 0:
		return nil, errors.New("routing: Config.ReportInterval must not be negative")
	}
	var inc [16]byte
	if _, err := rand.Read(inc[:]); err != nil {
		return nil, fmt.Errorf("routing: generating incarnation: %w", err)
	}
	backoff := cfg.Backoff
	conn := rangerconn.New(rangerconn.Settings{
		Target:       cfg.Target,
		APIKey:       cfg.APIKey,
		HTTPClient:   cfg.HTTPClient,
		ReadMaxBytes: cfg.ReadMaxBytes,
		Namespace:    cfg.Job.Namespace,
		Name:         cfg.Job.Name,
		Logger:       cfg.Logger,
		Prehashed:    cfg.Prehashed,
		Backoff:      backoff.Delay,
	})
	return &loadReporter{
		conn:        conn,
		reporterID:  id,
		incarnation: hex.EncodeToString(inc[:]),
		fixed:       cfg.ReportInterval,
		tracker:     loadcount.NewTracker(time.Now()),
		sem:         make(chan struct{}, 1),
	}, nil
}

// Generation implements loadcount.Drainer: a table drains into the load of
// the ranges of its assignment.
func (t *table) Generation() uint64 { return t.gen }

// Drain implements loadcount.Drainer. Every range is reported, idle ones as
// zero: a router sees the whole key space, and a range left out of the report
// would be taken by the balancer to carry the average load.
func (t *table) Drain(idle bool) []keyspace.RangeLoad {
	var es []keyspace.RangeLoad
	for i := range t.starts {
		sum, n := t.counters.Take(i)
		if sum > 0 || idle {
			es = append(es, keyspace.RangeLoad{Range: t.assign.Range(i), Load: sum, Samples: float64(n)})
		}
	}
	return es
}

// current is the table as a loadcount.Drainer, nil when there is none (a typed
// nil pointer in the interface would not compare equal).
func (c *Router) current() loadcount.Drainer {
	if t := c.table.Load(); t != nil {
		return t
	}
	return nil
}

// RecordLoad adds cost to the load of the range containing the application
// key key, for this Router's next load report (Config.ReportLoad). Pass 1 per
// request for request rate, or any application-defined unit (bytes,
// CPU-seconds). Non-positive, NaN and infinite costs are ignored. Each
// accepted call is also one sample of the report's Samples count, which lets
// the balancer tell load imbalance from sampling noise.
//
// The load is attributed to the range of the assignment the Router holds when
// it is recorded. Load recorded by a goroutine that read the assignment just
// before it was replaced still counts for the next two reports; later than
// that it is dropped.
//
// RecordLoad is the per-request hot path: lock-free, allocation-free, and
// sharded per range so concurrent callers do not contend. It does nothing
// when Config.ReportLoad is false, or before the first assignment. On a
// Prehashed job use RecordLoadKey.
func (c *Router) RecordLoad(key []byte, cost float64) {
	if c.load == nil {
		return
	}
	c.RecordLoadKey(c.watcher.Hash(key), cost)
}

// RecordLoadString is RecordLoad for a string key, without copying it.
func (c *Router) RecordLoadString(key string, cost float64) {
	if c.load == nil {
		return
	}
	c.RecordLoadKey(c.watcher.HashString(key), cost)
}

// RecordLoadKey is RecordLoad for a ready-made range key: the result of
// keyspace.Hash, or an application-computed hash on a Prehashed job.
func (c *Router) RecordLoadKey(key keyspace.Key, cost float64) {
	if c.load == nil || !(cost > 0) || math.IsInf(cost, 1) {
		return
	}
	t := c.table.Load()
	if t == nil {
		return
	}
	t.counters.Add(t.find(uint64(key)), cost)
}

// Incarnation returns this Router's random identity for load reports, empty
// when Config.ReportLoad is false. Ranger keeps one series of reports per
// (ReporterID, Incarnation), so a restarted process starts a new one.
func (c *Router) Incarnation() string {
	if c.load == nil {
		return ""
	}
	return c.load.incarnation
}

// FlushLoad reports the load recorded since the previous report now, instead
// of waiting for the next scheduled one. It is for shutdown paths and tests;
// the background loop keeps its own schedule. It is bounded by ctx and by the
// per-call deadline, and by ctx while waiting for a report already in flight.
// It does nothing, and returns nil, when Config.ReportLoad is false or no
// assignment has arrived yet (there are no ranges to attribute load to).
func (c *Router) FlushLoad(ctx context.Context) error {
	if c.load == nil {
		return nil
	}
	_, err := c.load.reportFlush(ctx, c, true)
	return err
}

// report sends one load report: the window ending now, with any window an
// earlier failure left unsent folded in. A failed window is kept for the next
// report (up to loadcount.MaxCarry).
func (l *loadReporter) report(ctx context.Context, c *Router) (*loadv1.ReportLoadResponse, error) {
	return l.reportFlush(ctx, c, false)
}

// reportFlush is report; with flush, a window still shorter than
// loadcount.MinWindow (a flush right after a report) is waited out, bounded
// by ctx, so everything recorded before the call is reported.
func (l *loadReporter) reportFlush(ctx context.Context, c *Router, flush bool) (*loadv1.ReportLoadResponse, error) {
	select {
	case l.sem <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	defer func() { <-l.sem }()

	now := time.Now()
	gen, loads, start, ok := l.tracker.Harvest(now, c.current)
	if !ok {
		return nil, nil
	}
	loads, start = l.tracker.Resume(now, loads, start)
	if wait := loadcount.MinWindow - now.Sub(start); flush && wait > 0 {
		l.tracker.Keep(loads, start)
		t := time.NewTimer(wait)
		select {
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
			return nil, ctx.Err()
		}
		now = time.Now()
		if gen, loads, start, ok = l.tracker.Harvest(now, c.current); !ok {
			return nil, nil
		}
		loads, start = l.tracker.Resume(now, loads, start)
	}
	if now.Sub(start) < loadcount.MinWindow {
		l.tracker.Keep(loads, start)
		return nil, nil
	}
	callCtx, cancel := context.WithTimeout(ctx, l.timeout(c))
	defer cancel()
	resp, err := l.conn.Load.ReportLoad(callCtx, &loadv1.ReportLoadRequest{
		Job:         l.conn.Ref,
		ReporterId:  l.reporterID,
		Incarnation: l.incarnation,
		Load:        loadcount.Report(gen, loads, start, now),
	})
	if err != nil {
		l.tracker.Keep(loads, start)
		return nil, err
	}
	return resp, nil
}

// timeout is the per-call deadline of one report.
func (l *loadReporter) timeout(c *Router) time.Duration {
	return min(max(c.reportInterval(), minReportTimeout), maxReportTimeout)
}

// reportInterval is how often to report: Config.ReportInterval when set,
// else the interval the server last announced, else DefaultReportInterval.
func (c *Router) reportInterval() time.Duration {
	if d := c.load.fixed; d > 0 {
		return max(d, minReportInterval)
	}
	if d := time.Duration(c.announced.Load()); d > 0 {
		return max(d, minReportInterval)
	}
	return DefaultReportInterval
}

// loop reports every interval until ctx ends. A failed report is retried soon
// (never slower than the normal cadence) and its window is carried into the
// next one: routing does not depend on reporting, so nothing else changes.
func (c *Router) loop(ctx context.Context) {
	log := c.load.conn.Logger
	failures, lag := 0, 0
	denied := false
	wait := jitter(c.reportInterval())
	for {
		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C:
		}
		resp, err := c.load.report(ctx, c)
		switch {
		case ctx.Err() != nil:
			return
		case err != nil:
			wait = min(c.load.conn.Backoff(failures), jitter(c.reportInterval()))
			if !denied && connect.CodeOf(err) == connect.CodePermissionDenied {
				denied = true
				log.Error("load report refused: "+permissionHint, "err", err)
			}
			if failures%warnEvery == 0 {
				log.Warn("load report failed; the window is kept for the next one", "err", err, "failures", failures+1, "in", wait)
			}
			failures++
		default:
			failures, denied = 0, false
			if d := resp.GetReportInterval().AsDuration(); d > 0 {
				c.announced.Store(int64(d))
			}
			wait = jitter(c.reportInterval())
			// A stream that fell behind the server is redialed after two
			// consecutive reports see it, like the Rangelet's heartbeats.
			if latest := resp.GetLatestGeneration(); latest > c.watcher.Generation() {
				if lag++; lag >= 2 {
					log.Warn("assignment stream is behind; redialing", "held", c.watcher.Generation(), "latest", latest)
					c.watcher.Redial()
					lag = 0
				}
			} else {
				lag = 0
			}
		}
	}
}

// jitter spreads d uniformly over ±10%, so routers started together do not
// report in lockstep.
func jitter(d time.Duration) time.Duration {
	return d - d/10 + time.Duration(mrand.Int64N(int64(d/5)+1))
}
