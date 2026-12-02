package store_test

import (
	"errors"
	"testing"
	"time"

	"github.com/reliant-labs/forge/pkg/testkit"

	"github.com/reliant-labs/ranger/internal/store"
)

func TestLeaseLifecycle(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")

	if _, err := h.st.GetLease(h.ctx, job); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("GetLease before any acquire = %v, want ErrNotFound", err)
	}

	a1 := mustAcquire(t, h, job, "a", testLeaseTTL)
	if a1.Epoch != 1 || a1.Holder != "a" || !a1.ExpiresAt.After(time.Now()) {
		t.Errorf("first lease = %+v", a1)
	}

	// Renewal keeps the epoch and pushes expiry out.
	h.exec(t, `UPDATE job_leases SET expires_at = now() + interval '1 second'`)
	a2 := mustAcquire(t, h, job, "a", testLeaseTTL)
	if a2.Epoch != 1 || !a2.ExpiresAt.After(a1.ExpiresAt.Add(-time.Second)) {
		t.Errorf("renewal = %+v (epoch must not change)", a2)
	}

	// Another holder cannot take a live lease; it is told who has it.
	cur, ok, err := h.st.AcquireLease(h.ctx, job, "b", testLeaseTTL)
	if err != nil || ok || cur.Holder != "a" || cur.Epoch != 1 || cur.Expired {
		t.Errorf("contended acquire = %+v, %v, %v", cur, ok, err)
	}

	// Once expired, another holder steals it with a bumped epoch.
	h.expireLease(t, job)
	if l, err := h.st.GetLease(h.ctx, job); err != nil || !l.Expired {
		t.Errorf("GetLease of lapsed lease = %+v, %v; want Expired", l, err)
	}
	b := mustAcquire(t, h, job, "b", testLeaseTTL)
	if b.Epoch != 2 || b.Holder != "b" {
		t.Errorf("steal = %+v, want epoch 2 holder b", b)
	}

	// The deposed holder can no longer renew while b's lease lives.
	if cur, ok, _ := h.st.AcquireLease(h.ctx, job, "a", testLeaseTTL); ok || cur.Holder != "b" {
		t.Errorf("deposed holder renewed: %+v, %v", cur, ok)
	}
}

func TestLeaseShortTTLExpiresByDatabaseClock(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	mustAcquire(t, h, job, "a", 300*time.Millisecond)
	if _, ok, _ := h.st.AcquireLease(h.ctx, job, "b", testLeaseTTL); ok {
		t.Fatal("stole a live lease")
	}
	// Nothing is faked: the lease lapses by the database's own clock.
	var b store.Lease
	testkit.Eventually(t, "b to steal the lapsed lease", func() bool {
		l, ok, err := h.st.AcquireLease(h.ctx, job, "b", testLeaseTTL)
		b = l
		return err == nil && ok
	}, testkit.Within(10*time.Second))
	if b.Epoch != 2 {
		t.Errorf("epoch after expiry steal = %d, want 2", b.Epoch)
	}
}

func TestLeaseSelfReacquireAfterLapse(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	mustAcquire(t, h, job, "a", testLeaseTTL)
	h.expireLease(t, job)
	// Nobody else took it: the same holder resumes with the same epoch, since
	// no other leader can have published in between.
	if l := mustAcquire(t, h, job, "a", testLeaseTTL); l.Epoch != 1 {
		t.Errorf("self re-acquire epoch = %d, want 1", l.Epoch)
	}
}

func TestReleaseLease(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	a := mustAcquire(t, h, job, "a", testLeaseTTL)

	if ok, err := h.st.ReleaseLease(h.ctx, store.Lease{JobID: job, Holder: "b", Epoch: a.Epoch}); err != nil || ok {
		t.Errorf("release by non-holder = %v, %v", ok, err)
	}
	if ok, err := h.st.ReleaseLease(h.ctx, store.Lease{JobID: job, Holder: "a", Epoch: a.Epoch + 1}); err != nil || ok {
		t.Errorf("release at wrong epoch = %v, %v", ok, err)
	}
	if ok, err := h.st.ReleaseLease(h.ctx, a); err != nil || !ok {
		t.Fatalf("release = %v, %v", ok, err)
	}
	b := mustAcquire(t, h, job, "b", testLeaseTTL)
	if b.Epoch != 2 {
		t.Errorf("acquire after release epoch = %d, want 2", b.Epoch)
	}
}

func TestLeaseValidation(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	if _, _, err := h.st.AcquireLease(h.ctx, "nope", "a", testLeaseTTL); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("unknown job = %v, want ErrNotFound", err)
	}
	if _, _, err := h.st.AcquireLease(h.ctx, job, "a", 0); !errors.Is(err, store.ErrInvalid) {
		t.Errorf("zero ttl = %v, want ErrInvalid", err)
	}
	if _, _, err := h.st.AcquireLease(h.ctx, job, "", testLeaseTTL); !errors.Is(err, store.ErrInvalid) {
		t.Errorf("empty holder = %v, want ErrInvalid", err)
	}
}
