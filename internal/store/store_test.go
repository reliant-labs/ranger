package store_test

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/reliant-labs/forge/pkg/orm"
	"github.com/reliant-labs/forge/pkg/svcerr"
	"github.com/reliant-labs/forge/pkg/testkit"

	forgedb "github.com/reliant-labs/ranger/db"
	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/store"
)

// harness is a store over a fresh, fully migrated Postgres.
type harness struct {
	st  store.Service
	db  *sql.DB
	ctx context.Context
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	client, ok := testkit.NewMigratedPostgresDB(t, forgedb.MigrationsFS).(*orm.Client)
	if !ok {
		t.Fatal("testkit database is not an *orm.Client")
	}
	st, err := store.New(store.Deps{DB: client, Logger: testkit.DiscardLogger()})
	if err != nil {
		t.Fatalf("store.New: %v", err)
	}
	return &harness{st: st, db: client.DB(), ctx: t.Context()}
}

// seedJob inserts a job row and returns its id.
func (h *harness) seedJob(t *testing.T, namespace, name, spec string) string {
	t.Helper()
	id := "job-" + namespace + "-" + name
	if spec == "" {
		spec = "{}"
	}
	if _, err := h.db.ExecContext(h.ctx, `INSERT INTO jobs (id, namespace, name, spec) VALUES ($1, $2, $3, $4::jsonb)`,
		id, namespace, name, spec); err != nil {
		t.Fatalf("seed job: %v", err)
	}
	return id
}

func (h *harness) exec(t *testing.T, query string, args ...any) {
	t.Helper()
	if _, err := h.db.ExecContext(h.ctx, query, args...); err != nil {
		t.Fatalf("exec %q: %v", query, err)
	}
}

// expireLease makes the job's lease lapse without waiting for the clock.
func (h *harness) expireLease(t *testing.T, jobID string) {
	t.Helper()
	h.exec(t, `UPDATE job_leases SET expires_at = now() - interval '1 second' WHERE job_id = $1`, jobID)
}

// assignment builds a valid wire assignment with one range per task, each
// task serving the range at its index.
func assignment(gen uint64, taskIDs ...string) *sharedv1.Assignment {
	a := &sharedv1.Assignment{
		Generation: gen,
		Stats:      &sharedv1.AssignmentStats{Imbalance: 1.25, KeyChurn: 0.5, TotalLoad: 42, Balancer: "test-balancer", Reason: "test"},
		Ranges:     &sharedv1.RangeTable{},
	}
	for i, id := range taskIDs {
		a.Tasks = append(a.Tasks, &sharedv1.AssignedTask{TaskId: id, Incarnation: "inc", Address: fmt.Sprintf("10.0.0.%d:80", i)})
		delta := uint64(0)
		if i > 0 {
			delta = 1 << 61
		}
		a.Ranges.StartDeltas = append(a.Ranges.StartDeltas, delta)
		a.Ranges.ReplicaCounts = append(a.Ranges.ReplicaCounts, 1)
		a.Ranges.ReplicaTasks = append(a.Ranges.ReplicaTasks, uint32(i))
		a.Ranges.ReplicaSince = append(a.Ranges.ReplicaSince, 0)
	}
	return a
}

// testLeaseTTL is the lease a test holds as a precondition. A lease lapses
// by the database's clock, so a test that takes longer than its TTL is
// fenced for a reason it does not test: TestPublishAssignmentSkipsAhead once
// ran for 148s on a starved machine and its first publish failed "lease
// fenced" on a one-minute lease. No test runs for a day; a test about expiry
// lapses its lease on purpose (expireLease, or a short TTL of its own).
const testLeaseTTL = 24 * time.Hour

func mustAcquire(t *testing.T, h *harness, jobID, holder string, ttl time.Duration) store.Lease {
	t.Helper()
	l, ok, err := h.st.AcquireLease(h.ctx, jobID, holder, ttl)
	if err != nil || !ok {
		t.Fatalf("AcquireLease(%s,%s) = %+v, %v, %v; want acquired", jobID, holder, l, ok, err)
	}
	return l
}

var errUnauth = svcerr.ErrUnauthenticated
