// Package distributor is Ranger's Distributor (Slicer §4.2): every control
// plane replica runs one, serving assignment reads and watches from an
// in-memory cache of each job's latest generation.
//
// The cache is fed by Postgres LISTEN/NOTIFY (store.ListenAssignments: every
// publish, on any replica, names its job and generation) with a periodic
// batched poll (store.LatestGenerations, one query for every cached job) as
// the backstop, because NOTIFY is lost across a reconnect. A job is cached
// while it has watchers or readers and for EvictAfter after the last of them.
//
// The distributor, not the numbers, is the authority: the cache always holds
// what the store last said is latest, and a generation that went DOWN (the
// history was restored from a backup) or a job id that changed is installed
// and offered to watchers just like a newer generation. A job the store no
// longer knows (deleted) ends its watchers with ErrJobDeleted.
//
// Remaining edge case: after a restore a leader may republish the SAME
// generation number with different content (when no task had applied the
// lost generation yet). The distributor sees only (job id, generation), so it
// cannot tell the two apart and keeps the content it already cached until
// the next publish or an eviction.
//
// For watchers that accept deltas (docs/design/delta-watch.md) each cached
// version also carries its digest and the deltas that lead to it from the
// few generations before, computed once when the version is installed; a
// watch stream picks from them by what its watcher holds (Version.Plan).
//
// Fan-out never blocks: each subscriber has a one-value slot holding the
// newest assignment and a one-element wake-up channel. A slow watcher simply
// skips straight to the newest assignment when it next reads; it never
// delays the broadcaster or other watchers. Store reads are bounded: a job's
// loads are serialized (so installs for one job stay ordered) and run on a
// fixed pool of workers, so a hung read of one job delays no other.
package distributor

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/config"
	"github.com/reliant-labs/ranger/internal/metrics"
	"github.com/reliant-labs/ranger/internal/store"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

// Defaults for a RangerConfig whose field is unset.
const (
	defaultPollInterval = 5 * time.Second
	defaultEvictAfter   = time.Minute
	// defaultMaxWatches is the per-principal cap on concurrent watches.
	defaultMaxWatches = 4096
	// fetchTimeout bounds one store read made on behalf of the cache.
	fetchTimeout = 10 * time.Second
	// refreshWorkers is the size of the pool that reloads changed jobs.
	refreshWorkers = 8
)

// resyncKey is the queue key that asks for a batched check of every cached
// job; it can never collide with a job id.
const resyncKey = ""

// Deps holds dependencies for the distributor package.
type Deps struct {
	Logger *slog.Logger
	// Config supplies the poll and eviction intervals and the per-principal
	// watch cap (nil: defaults).
	Config *config.RangerConfig
	// Store is where assignments are read and their publication is heard.
	Store Store
}

//forge:contract
type service struct {
	deps       Deps
	poll       time.Duration
	evic       time.Duration
	maxWatches int
	deltas     bool
	now        func() time.Time

	mu   sync.Mutex
	jobs map[string]*entry
	// watchers and perPrincipal count open subscriptions, guarded by mu.
	watchers     int
	perPrincipal map[string]int

	// The refresh queue: job ids (or resyncKey) waiting for a worker, each
	// once, with the generation the store was last said to hold. Guarded by
	// qmu; workers sleep on qcond.
	qmu   sync.Mutex
	qcond *sync.Cond
	queue []string
	want  map[string]uint64
}

// entry is one cached job.
type entry struct {
	id string
	// load is a one-slot semaphore serializing store reads of this job, so
	// two loads can never install out of order and concurrent first loads
	// collapse into one.
	load chan struct{}

	// The fields below are guarded by service.mu.

	// loaded is true once a store read of the job completed; latest is nil
	// when the job had published nothing then.
	loaded bool
	latest *Version
	// model is latest decoded (nil when deltas are off or it did not
	// decode): what the next publish's delta is computed from. Only the
	// entry holds it, so a Version still being sent to a slow watcher
	// never pins a decoded assignment.
	model *keyspace.Assignment
	// stale is set when a refresh found a load already in flight: that load
	// may have read the store before the publish being refreshed for, so its
	// holder reads once more before releasing the slot.
	stale bool
	subs  map[*Subscription]struct{}
	// idleSince is when the entry was last used with no subscriber; zero
	// while it has any.
	idleSince time.Time
}

// generation is the cached generation (0: none). Callers hold service.mu.
func (e *entry) generation() uint64 { return e.latest.Wire().GetGeneration() }

// New creates the distributor. It does nothing until Run starts listening.
//
// forge:constructor
func New(deps Deps) (Service, error) {
	if deps.Store == nil {
		return nil, errors.New("distributor: Deps.Store is required")
	}
	if deps.Logger == nil {
		deps.Logger = slog.Default()
	}
	s := &service{
		deps:         deps,
		poll:         positive(deps.Config.GetDistributorPollInterval().AsDuration(), defaultPollInterval),
		evic:         positive(deps.Config.GetDistributorEvictAfter().AsDuration(), defaultEvictAfter),
		maxWatches:   defaultMaxWatches,
		deltas:       !deps.Config.GetDisableWatchDeltas(),
		now:          time.Now,
		jobs:         map[string]*entry{},
		perPrincipal: map[string]int{},
		want:         map[string]uint64{},
	}
	if n := int(deps.Config.GetMaxWatchesPerPrincipal()); n > 0 {
		s.maxWatches = n
	}
	s.qcond = sync.NewCond(&s.qmu)
	return s, nil
}

// Run feeds the cache until ctx is done: it listens for published
// assignments, and every poll interval checks the latest generation of every
// cached job in one query and evicts jobs nobody has used for a while. It
// returns nil on shutdown. Open subscriptions stay valid; their streams end
// with their own contexts.
//
// forge:no-observe
func (s *service) Run(ctx context.Context) error {
	var wg sync.WaitGroup

	stop := context.AfterFunc(ctx, func() {
		s.qmu.Lock()
		s.qcond.Broadcast()
		s.qmu.Unlock()
	})
	defer stop()
	for range refreshWorkers {
		wg.Go(func() { s.worker(ctx) })
	}

	wg.Go(func() {
		// The listener's callback must not block: it only queues.
		err := s.deps.Store.ListenAssignments(ctx, s.heard)
		if err != nil && ctx.Err() == nil {
			s.deps.Logger.ErrorContext(ctx, "distributor: assignment listener stopped", "error", err)
		}
	})

	ticker := time.NewTicker(s.poll)
	defer ticker.Stop()
	defer wg.Wait()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			s.evictIdle()
			s.schedule(resyncKey, 0)
		}
	}
}

// heard handles one publish notification: jobID is empty after the listener
// reconnected (everything may have changed).
func (s *service) heard(jobID string, gen uint64) {
	if jobID == "" {
		s.schedule(resyncKey, 0)
		return
	}
	s.mu.Lock()
	e := s.jobs[jobID]
	// A notification for the generation already held is the common case on
	// the replica that did the publishing; any other number — higher, or
	// lower after a restore — means the store and the cache disagree.
	skip := e == nil || (e.loaded && e.generation() == gen)
	s.mu.Unlock()
	if !skip {
		s.schedule(jobID, gen)
	}
}

// schedule queues key for a worker, remembering gen as the generation the
// store is believed to hold. A key already queued just has its generation
// updated.
func (s *service) schedule(key string, gen uint64) {
	s.qmu.Lock()
	defer s.qmu.Unlock()
	if _, queued := s.want[key]; !queued {
		s.queue = append(s.queue, key)
	}
	s.want[key] = gen
	s.qcond.Signal()
}

// next blocks for the next queued key; ok is false once ctx is done.
func (s *service) next(ctx context.Context) (key string, gen uint64, ok bool) {
	s.qmu.Lock()
	defer s.qmu.Unlock()
	for len(s.queue) == 0 && ctx.Err() == nil {
		s.qcond.Wait()
	}
	if ctx.Err() != nil {
		return "", 0, false
	}
	key = s.queue[0]
	s.queue = s.queue[1:]
	gen = s.want[key]
	delete(s.want, key)
	return key, gen, true
}

func (s *service) worker(ctx context.Context) {
	for {
		key, gen, ok := s.next(ctx)
		if !ok {
			return
		}
		if key == resyncKey {
			s.refreshAll(ctx)
			continue
		}
		s.refresh(ctx, key, gen)
	}
}

// Subscribe registers a watcher of jobID's assignment on behalf of principal
// (store.Principal.Key) and returns its subscription, already holding the
// newest assignment this replica has (nil when the job has published none).
// The caller must Close it. jobID must be a resolved job id; the caller has
// authorized access to it. A principal already holding the configured
// maximum of watches is refused with ErrTooManyWatches.
//
// forge:no-observe
func (s *service) Subscribe(ctx context.Context, jobID, principal string) (*Subscription, error) {
	if jobID == "" {
		return nil, fmt.Errorf("%w: empty job id", store.ErrInvalid)
	}
	sub := &Subscription{wake: make(chan struct{}, 1), done: make(chan struct{})}

	s.mu.Lock()
	if s.perPrincipal[principal] >= s.maxWatches {
		s.mu.Unlock()
		metrics.RecordWatchRefused(ctx)
		return nil, fmt.Errorf("%w: %d concurrent watches", ErrTooManyWatches, s.maxWatches)
	}
	e := s.entryLocked(jobID)
	e.subs[sub] = struct{}{}
	e.idleSince = time.Time{}
	s.watchers++
	s.perPrincipal[principal]++
	if e.latest != nil {
		sub.offer(e.latest)
	}
	loaded := e.loaded
	s.mu.Unlock()
	sub.closeFn = func() { s.unsubscribe(e, sub, principal) }
	metrics.AddWatchers(ctx, 1)

	if !loaded {
		// First use on this replica: load the latest generation now rather
		// than waiting for the next publish or poll. The load installs into
		// every subscriber of the entry, this one included.
		if err := s.ensureLoaded(ctx, e); err != nil {
			sub.Close()
			return nil, err
		}
	}
	return sub, nil
}

// Latest returns the newest assignment of jobID. The job is loaded into the
// cache on first use even when nobody watches it, and then kept fresh like
// any cached job until EvictAfter after its last use, so repeated reads cost
// no store query. It is store.ErrNotFound when the job has published none.
func (s *service) Latest(ctx context.Context, jobID string) (*sharedv1.Assignment, error) {
	if jobID == "" {
		return nil, fmt.Errorf("%w: empty job id", store.ErrInvalid)
	}
	s.mu.Lock()
	e := s.entryLocked(jobID)
	if len(e.subs) == 0 {
		e.idleSince = s.now()
	}
	loaded := e.loaded
	s.mu.Unlock()

	if !loaded {
		if err := s.ensureLoaded(ctx, e); err != nil {
			return nil, err
		}
	}
	s.mu.Lock()
	a := e.latest.Wire()
	s.mu.Unlock()
	if a == nil {
		return nil, store.ErrNotFound
	}
	return a, nil
}

// Watchers is the number of open subscriptions on this replica.
func (s *service) Watchers() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.watchers
}

// entryLocked returns jobID's cache entry, creating it. Callers hold s.mu.
func (s *service) entryLocked(jobID string) *entry {
	e := s.jobs[jobID]
	if e == nil {
		e = &entry{
			id:        jobID,
			load:      make(chan struct{}, 1),
			subs:      map[*Subscription]struct{}{},
			idleSince: s.now(),
		}
		s.jobs[jobID] = e
	}
	return e
}

func (s *service) unsubscribe(e *entry, sub *Subscription, principal string) {
	s.mu.Lock()
	removed := false
	if _, ok := e.subs[sub]; ok {
		delete(e.subs, sub)
		removed = true
		s.watchers--
		if s.perPrincipal[principal]--; s.perPrincipal[principal] <= 0 {
			delete(s.perPrincipal, principal)
		}
		if len(e.subs) == 0 {
			e.idleSince = s.now()
		}
	}
	s.mu.Unlock()
	if removed {
		metrics.AddWatchers(context.Background(), -1)
	}
}

// lock takes e's load slot, or fails when ctx ends first.
func (e *entry) lock(ctx context.Context) error {
	select {
	case e.load <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// tryLock takes e's load slot if it is free.
func (e *entry) tryLock() bool {
	select {
	case e.load <- struct{}{}:
		return true
	default:
		return false
	}
}

// ensureLoaded loads e from the store unless a load completed meanwhile:
// concurrent first uses of a job wait on one another and share one read.
func (s *service) ensureLoaded(ctx context.Context, e *entry) error {
	if err := e.lock(ctx); err != nil {
		return err
	}
	s.mu.Lock()
	if e.loaded && !e.stale {
		<-e.load
		s.mu.Unlock()
		return nil
	}
	s.mu.Unlock()
	return s.reload(ctx, e)
}

// reload reads e's latest assignment from the store and installs it, again
// for as long as a refresh asked for a newer read meanwhile. The caller holds
// e's load slot and reload releases it — under s.mu, together with the final
// stale check, so a refresh can never mark e stale after the last read yet
// fail to take the slot. Holding the slot for the whole read is what keeps
// installs of one job in the order the store was read.
func (s *service) reload(ctx context.Context, e *entry) error {
	for {
		s.mu.Lock()
		e.stale = false
		s.mu.Unlock()

		err := s.loadOnce(ctx, e)

		s.mu.Lock()
		if err != nil || !e.stale {
			<-e.load
			s.mu.Unlock()
			return err
		}
		s.mu.Unlock()
	}
}

// loadOnce is one bounded store read of e's latest assignment, installed.
func (s *service) loadOnce(ctx context.Context, e *entry) error {
	ctx, cancel := context.WithTimeout(ctx, fetchTimeout)
	defer cancel()
	a, _, err := s.deps.Store.LatestAssignment(ctx, e.id)
	if errors.Is(err, store.ErrNotFound) {
		a, err = nil, nil
	}
	if err != nil {
		return fmt.Errorf("distributor: load assignment of job %s: %w", e.id, err)
	}
	// Build the version (decode, digest, delta) outside s.mu: e's load slot,
	// held by the caller, already keeps prev from changing under us.
	s.mu.Lock()
	prev, prevModel := e.latest, e.model
	s.mu.Unlock()
	if sameAssignment(prev.Wire(), a) {
		s.install(e, prev, prevModel)
		return nil
	}
	v, m := newVersion(prev, prevModel, a, s.deltas)
	s.install(e, v, m)
	return nil
}

// refresh reloads the cached job jobID when the store holds a generation
// other than the cached one. want is the generation the store is believed to
// hold. Jobs not in the cache are ignored. A refresh never waits on a load
// already in flight for the job (that would park a pool worker behind a hung
// read): it marks the entry stale and the load's holder reads again.
func (s *service) refresh(ctx context.Context, jobID string, want uint64) {
	s.mu.Lock()
	e := s.jobs[jobID]
	if e == nil || (e.loaded && e.generation() == want) {
		s.mu.Unlock()
		return
	}
	e.stale = true
	got := e.tryLock()
	s.mu.Unlock()
	if !got {
		return
	}
	if err := s.reload(ctx, e); err != nil && ctx.Err() == nil {
		s.deps.Logger.WarnContext(ctx, "distributor: refresh failed", "job_id", jobID, "error", err)
	}
}

// refreshAll checks every cached job with ONE store query and queues a
// reload of those whose generation differs from the store's, higher or
// lower. A job the store no longer has is dropped and its watchers told.
func (s *service) refreshAll(ctx context.Context) {
	s.mu.Lock()
	ids := make([]string, 0, len(s.jobs))
	for id := range s.jobs {
		ids = append(ids, id)
	}
	s.mu.Unlock()
	if len(ids) == 0 {
		return
	}

	qctx, cancel := context.WithTimeout(ctx, fetchTimeout)
	latest, err := s.deps.Store.LatestGenerations(qctx, ids)
	cancel()
	if err != nil {
		if ctx.Err() == nil {
			s.deps.Logger.WarnContext(ctx, "distributor: poll latest generations failed", "jobs", len(ids), "error", err)
		}
		return
	}
	for _, id := range ids {
		gen, exists := latest[id]
		if !exists {
			s.dropDeleted(id)
			continue
		}
		s.mu.Lock()
		e := s.jobs[id]
		changed := e != nil && (!e.loaded || e.generation() != gen)
		s.mu.Unlock()
		if changed {
			s.schedule(id, gen)
		}
	}
}

// dropDeleted forgets jobID and ends its subscriptions with ErrJobDeleted.
func (s *service) dropDeleted(jobID string) {
	s.mu.Lock()
	e := s.jobs[jobID]
	delete(s.jobs, jobID)
	var subs []*Subscription
	if e != nil {
		for sub := range e.subs {
			subs = append(subs, sub)
		}
	}
	s.mu.Unlock()
	for _, sub := range subs {
		sub.end(ErrJobDeleted)
	}
}

// install makes v (nil: no assignment), decoded as m, the cached version of
// e and offers it to every subscriber, unless it is the one already cached.
// It installs any other generation, lower included: the store is the
// authority.
func (s *service) install(e *entry, v *Version, m *keyspace.Assignment) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e.loaded = true
	if sameAssignment(e.latest.Wire(), v.Wire()) {
		return
	}
	e.latest, e.model = v, m
	for sub := range e.subs {
		sub.offer(v)
	}
}

// evictIdle drops jobs that have had no subscriber or reader for EvictAfter.
func (s *service) evictIdle() {
	now := s.now()
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, e := range s.jobs {
		if len(e.subs) == 0 && !e.idleSince.IsZero() && now.Sub(e.idleSince) >= s.evic {
			delete(s.jobs, id)
		}
	}
}

// sameAssignment reports whether a and b are the same version of the same
// job: both absent, or equal job id and generation.
func sameAssignment(a, b *sharedv1.Assignment) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.GetJobId() == b.GetJobId() && a.GetGeneration() == b.GetGeneration()
}

func positive(d, def time.Duration) time.Duration {
	if d <= 0 {
		return def
	}
	return d
}
