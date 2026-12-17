package distributor

import (
	"errors"
	"sync"

	"github.com/reliant-labs/forge/pkg/svcerr"

	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
)

// sentinel is an error that unwraps to the svcerr error a handler wants on the
// wire (kind carries the client-visible message), so svcerr.Wrap maps it with
// no per-service switch.
type sentinel struct {
	msg  string
	kind error
}

func (e *sentinel) Error() string { return e.msg }
func (e *sentinel) Unwrap() error { return e.kind }

var (
	// ErrJobDeleted ends the subscriptions of a job the store no longer
	// knows (svcerr: NotFound). A watching client redials, re-resolves the
	// job's name and so finds a recreated job under it.
	ErrJobDeleted error = &sentinel{"job was deleted", svcerr.NotFound("job was deleted")}

	// ErrTooManyWatches refuses a Subscribe from a principal that already
	// holds the configured maximum of concurrent watches (svcerr:
	// ResourceExhausted).
	ErrTooManyWatches error = &sentinel{"too many concurrent watches for this credential", svcerr.ResourceExhausted("too many concurrent watches for this credential")}
)

// Subscription is one watcher of a job's assignment. The distributor never
// blocks on it: it keeps only the newest assignment offered and signals C, so
// a reader that falls behind skips the assignments in between. The newest is
// the distributor's latest, which can be a LOWER generation or another job's
// id than an earlier one (a restored history, a recreated job): compare
// against what was last read, never assume it only grows.
type Subscription struct {
	wake    chan struct{}
	done    chan struct{}
	closeFn func()
	once    sync.Once

	mu      sync.Mutex
	latest  *Version
	err     error
	endOnce sync.Once
}

// C is signalled (non-blockingly, coalesced) whenever the newest assignment
// changed. Read it with Latest.
func (s *Subscription) C() <-chan struct{} { return s.wake }

// Done is closed when the distributor ends the subscription: the job was
// deleted. Err then says why.
func (s *Subscription) Done() <-chan struct{} { return s.done }

// Err is nil until Done is closed, then the reason (errors.Is ErrJobDeleted).
func (s *Subscription) Err() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

// Latest returns the newest assignment offered to the subscription, nil
// before the job's first. The result is shared and must not be modified.
func (s *Subscription) Latest() *sharedv1.Assignment { return s.Version().Wire() }

// Version returns the newest version offered to the subscription — the
// assignment with its digest and the deltas that lead to it — nil before the
// job's first. It is shared and immutable.
func (s *Subscription) Version() *Version {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.latest
}

// Close ends the subscription. It is idempotent.
func (s *Subscription) Close() {
	s.once.Do(func() {
		if s.closeFn != nil {
			s.closeFn()
		}
	})
}

// offer replaces the slot with v unless it already holds that version, and
// signals C. It never blocks.
func (s *Subscription) offer(v *Version) {
	s.mu.Lock()
	if sameAssignment(s.latest.Wire(), v.Wire()) {
		s.mu.Unlock()
		return
	}
	s.latest = v
	s.mu.Unlock()
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// end finishes the subscription with err (the first call wins).
func (s *Subscription) end(err error) {
	s.endOnce.Do(func() {
		if err == nil {
			err = errors.New("distributor: subscription ended")
		}
		s.mu.Lock()
		s.err = err
		s.mu.Unlock()
		close(s.done)
	})
}
