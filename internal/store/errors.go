package store

import (
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/reliant-labs/forge/pkg/svcerr"
)

// sentinel is an error that identifies one condition and unwraps to the
// svcerr kind a handler wants on the wire.
type sentinel struct {
	msg  string
	kind error
}

func (e *sentinel) Error() string { return e.msg }
func (e *sentinel) Unwrap() error { return e.kind }

// Sentinel errors. Each unwraps to the svcerr kind a handler wants on the
// wire, so `return nil, svcerr.Wrap(err)` maps them with no per-service
// switch, while errors.Is(err, store.ErrX) still identifies the exact
// condition.
var (
	// ErrNotFound means the job, assignment, lease or key asked for does not
	// exist (svcerr: NotFound).
	ErrNotFound error = &sentinel{"not found", svcerr.ErrNotFound}

	// ErrFenced means the caller's lease no longer holds: another holder (or a
	// newer epoch) owns the job, or the lease expired. The caller must stop
	// acting as leader (svcerr: FailedPrecondition).
	ErrFenced error = &sentinel{"lease fenced: not the current leader", svcerr.ErrFailedPrecondition}

	// ErrConflict means an optimistic write lost: the assignment generation
	// published is not latest+1 (svcerr: Aborted).
	ErrConflict error = &sentinel{"generation conflict", svcerr.ErrAborted}

	// ErrStale means a LEASED publish was refused because a fact it relied
	// on no longer holds: a task it dropped as dead has heartbeated since.
	// The caller recomputes from fresh rows (svcerr: Aborted).
	ErrStale error = &sentinel{"lease facts are stale", svcerr.ErrAborted}

	// ErrInvalid means the input cannot be stored as given (svcerr:
	// InvalidArgument).
	ErrInvalid error = &sentinel{"invalid input", svcerr.ErrInvalidArgument}

	// ErrResourceExhausted means a bound was hit: a job already has as many
	// router incarnations reporting load as ranger.max_load_reporters allows
	// (svcerr: ResourceExhausted).
	ErrResourceExhausted error = &sentinel{"resource exhausted", svcerr.ErrResourceExhausted}

	// ErrInvalidAPIKey means a presented API key is malformed, unknown,
	// revoked, expired or wrong. The cause is never narrowed, so a caller
	// learns nothing about which (svcerr: Unauthenticated).
	ErrInvalidAPIKey error = &sentinel{"invalid API key", svcerr.ErrUnauthenticated}
)

const (
	pgForeignKeyViolation = "23503"
	pgUniqueViolation     = "23505"
)

// pgCode returns the SQLSTATE of a Postgres error in err's chain, or "".
func pgCode(err error) string {
	var pe *pgconn.PgError
	if errors.As(err, &pe) {
		return pe.Code
	}
	return ""
}

func invalidf(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalid, fmt.Sprintf(format, args...))
}
