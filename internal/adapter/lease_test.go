package adapter_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/reliant-labs/forge/pkg/testkit"

	adapterv1 "github.com/reliant-labs/ranger/gen/ranger/adapter/v1"
	"github.com/reliant-labs/ranger/internal/jobinfo"
	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/rangerclient/rangertest"
)

// These tests guard the LEASED safety properties through the adapter: what
// the application is told must stop being true when the lease does. They
// exercise existing behavior.

// leasedActive starts task "a" in a LEASED job, with the low half ACTIVE under
// a lease, and returns the harness and a handle taken on the low key.
func leasedActive(t *testing.T, lease time.Duration) (*harness, *adapterv1.AcquireHandleResponse) {
	t.Helper()
	h := newHarness(t, harnessOpts{info: jobinfo.Info{Leased: true}, fakeOpts: []rangertest.Option{rangertest.WithLeases(lease)}})
	ctx := context.Background()
	if _, err := h.rangelet.Start(ctx, &adapterv1.StartRequest{}); err != nil {
		t.Fatal(err)
	}
	testkit.Eventually(t, "a heartbeat", func() bool { return len(h.fake.Heartbeats()) > 0 })
	inc := h.fake.Heartbeats()[0].Request.GetIncarnation()
	as := rangertest.Assignment(2,
		rangertest.RangeAssignment(0, rangertest.RepState("a", 2, keyspace.StateActive)),
		rangertest.RangeAssignment(half, rangertest.Rep("b", 1)))
	as.Leased = true
	task := as.Tasks["a"]
	task.Incarnation = rangertest.Incarnation(as.JobID, "a", inc)
	as.Tasks["a"] = task
	h.fake.Publish(as)
	wctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if _, err := h.rangelet.GetStatus(wctx, &adapterv1.RangeletServiceGetStatusRequest{WaitReady: true}); err != nil {
		t.Fatal(err)
	}
	ah, err := h.rangelet.AcquireHandle(wctx, &adapterv1.AcquireHandleRequest{Key: low, Wait: true})
	if err != nil || !ah.GetOwned() {
		t.Fatalf("AcquireHandle = %v, %v; want owned", ah, err)
	}
	return h, ah
}

func owns(t *testing.T, h *harness) bool {
	t.Helper()
	r, err := h.rangelet.Owns(context.Background(), &adapterv1.OwnsRequest{Keys: []*adapterv1.Key{low}})
	if err != nil {
		t.Fatal(err)
	}
	return r.GetOwned()[0]
}

// TestLeaseLapseEndsOwnership: when the lease cannot be renewed, the task
// stops owning the key within the lease duration, a handle taken before is no
// longer continuous, and an open WatchOwnership stream reports the range
// released.
func TestLeaseLapseEndsOwnership(t *testing.T) {
	for name, lapse := range map[string]func(*harness){
		"heartbeats fail":     func(h *harness) { h.fake.FailHeartbeats(errors.New("control plane down")) },
		"leases are withheld": func(h *harness) { h.fake.WithholdLeases(true) },
	} {
		t.Run(name, func(t *testing.T) {
			const lease = 1500 * time.Millisecond
			h, ah := leasedActive(t, lease)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			stream, err := h.rangelet.WatchOwnership(ctx, &adapterv1.WatchOwnershipRequest{})
			if err != nil {
				t.Fatal(err)
			}
			first, err := stream.Receive()
			if err != nil || !first.GetInitial() || len(first.GetAcquired()) != 1 {
				t.Fatalf("first watch message = %v, %v; want the low range acquired", first, err)
			}
			if !owns(t, h) {
				t.Fatal("the task does not own its key under a live lease")
			}
			if c, _ := h.rangelet.CheckHandle(ctx, &adapterv1.CheckHandleRequest{HandleId: ah.GetHandleId()}); !c.GetKnown() || !c.GetContinuous() {
				t.Fatalf("CheckHandle under a live lease = %v", c)
			}

			lapse(h)

			released := make(chan *adapterv1.WatchOwnershipResponse, 1)
			go func() {
				for {
					m, err := stream.Receive()
					if err != nil {
						return
					}
					if len(m.GetReleased()) > 0 {
						released <- m
						return
					}
				}
			}()
			testkit.Eventually(t, "ownership to end with the lease", func() bool { return !owns(t, h) })
			if c, err := h.rangelet.CheckHandle(ctx, &adapterv1.CheckHandleRequest{HandleId: ah.GetHandleId()}); err != nil || !c.GetKnown() || c.GetContinuous() {
				t.Fatalf("CheckHandle after the lapse = %v, %v; want known and not continuous", c, err)
			}
			m := testkit.Receive(t, "the watch stream to report the range released", released)
			if len(m.GetReleased()) != 1 || m.GetReleased()[0].GetEnd() != half {
				t.Fatalf("released = %v, want the low half", m.GetReleased())
			}
		})
	}
}

// TestHandleIDsAreNotPortableAcrossAdapters: a handle names state inside one
// adapter process; another adapter (or a restarted one) answers unknown,
// never continuous, so a stale handle cannot vouch for ownership.
func TestHandleIDsAreNotPortableAcrossAdapters(t *testing.T) {
	a, ah := leasedActive(t, 2*time.Second)
	b := newHarness(t, harnessOpts{info: jobinfo.Info{Leased: true}, fakeOpts: []rangertest.Option{rangertest.WithLeases(2 * time.Second)}})
	ctx := context.Background()
	if c, err := a.rangelet.CheckHandle(ctx, &adapterv1.CheckHandleRequest{HandleId: ah.GetHandleId()}); err != nil || !c.GetKnown() || !c.GetContinuous() {
		t.Fatalf("A does not know its own handle: %v, %v", c, err)
	}
	c, err := b.rangelet.CheckHandle(ctx, &adapterv1.CheckHandleRequest{HandleId: ah.GetHandleId()})
	if err != nil || c.GetKnown() || c.GetContinuous() {
		t.Fatalf("B answered %v, %v for A's handle; want known=false, continuous=false", c, err)
	}
}
