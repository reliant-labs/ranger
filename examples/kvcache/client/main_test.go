package main

import (
	"context"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/rangerclient/rangertest"
	"github.com/reliant-labs/ranger/pkg/routing"
)

func TestKeyPickerRangeAndSkew(t *testing.T) {
	const n = 1000
	for _, skew := range []float64{0, 1.2} {
		pick := keyPicker(rand.New(rand.NewSource(1)), n, skew)
		counts := make([]int, n)
		for i := 0; i < 20000; i++ {
			k := pick()
			if k < 0 || k >= n {
				t.Fatalf("skew %v: key %d outside [0, %d)", skew, k, n)
			}
			counts[k]++
		}
		if skewed := counts[0] > 1000; skewed != (skew != 0) {
			t.Errorf("skew %v: key 0 drawn %d times", skew, counts[0])
		}
	}
}

// assignTo is a one-task assignment at generation gen sending every key to addr.
func assignTo(gen uint64, addr string) *keyspace.Assignment {
	a := rangertest.Even(gen, gen, "x")
	a.Tasks["x"] = keyspace.Task{ID: "x", Address: addr}
	return a
}

func TestMisdirectedRequestRetriesOnNewerAssignment(t *testing.T) {
	var staleHits, freshHits int
	firstMisdirect := make(chan struct{}, 1)
	stale := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		staleHits++
		select {
		case firstMisdirect <- struct{}{}:
		default:
		}
		w.WriteHeader(http.StatusMisdirectedRequest)
	}))
	defer stale.Close()
	fresh := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		freshHits++
		w.WriteHeader(http.StatusNoContent)
	}))
	defer fresh.Close()

	fake := rangertest.New(t)
	fake.Publish(assignTo(1, strings.TrimPrefix(stale.URL, "http://")))
	ck, err := routing.New(routing.Config{Config: fake.Config()})
	if err != nil {
		t.Fatal(err)
	}
	if err := ck.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer ck.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := ck.Ready(ctx); err != nil {
		t.Fatal(err)
	}

	// Ownership moves to the fresh server shortly after the first 421.
	go func() {
		<-firstMisdirect
		fake.Publish(assignTo(2, strings.TrimPrefix(fresh.URL, "http://")))
	}()

	c := &client{ck: ck, http: http.DefaultClient, wait: 5 * time.Second, writeRatio: 1}
	st := &stats{perTask: map[string]uint64{}}
	c.do(ctx, rand.New(rand.NewSource(1)), "user:1", st)

	if st.misroutes != 1 || st.retried != 1 || st.ok != 1 || st.errs != 0 {
		t.Fatalf("stats = %+v, want 1 misroute, 1 retry, 1 ok, 0 errors", *st)
	}
	if staleHits != 1 || freshHits != 1 {
		t.Fatalf("stale hit %d times, fresh %d, want 1 and 1", staleHits, freshHits)
	}
	if st.perTask["x"] != 1 {
		t.Fatalf("per-task = %v", st.perTask)
	}
}

// The new owner can hear of a move after the client does, and answer 421 too.
func TestMisdirectedRequestOutwaitsANewOwnerThatIsBehind(t *testing.T) {
	firstMisdirect := make(chan struct{}, 1)
	stale := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		select {
		case firstMisdirect <- struct{}{}:
		default:
		}
		w.WriteHeader(http.StatusMisdirectedRequest)
	}))
	defer stale.Close()
	var freshHits int
	fresh := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if freshHits++; freshHits == 1 {
			w.WriteHeader(http.StatusMisdirectedRequest)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer fresh.Close()

	fake := rangertest.New(t)
	fake.Publish(assignTo(1, strings.TrimPrefix(stale.URL, "http://")))
	ck, err := routing.New(routing.Config{Config: fake.Config()})
	if err != nil {
		t.Fatal(err)
	}
	if err := ck.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer ck.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := ck.Ready(ctx); err != nil {
		t.Fatal(err)
	}
	go func() {
		<-firstMisdirect
		fake.Publish(assignTo(2, strings.TrimPrefix(fresh.URL, "http://")))
	}()

	c := &client{ck: ck, http: http.DefaultClient, wait: 5 * time.Second, writeRatio: 1}
	st := &stats{perTask: map[string]uint64{}}
	c.do(ctx, rand.New(rand.NewSource(1)), "user:1", st)

	if st.ok != 1 || st.errs != 0 {
		t.Fatalf("stats = %+v, want 1 ok, 0 errors", *st)
	}
}

func TestFormatShares(t *testing.T) {
	for _, tc := range []struct {
		name  string
		delta map[string]uint64
		want  string
	}{
		{"even", map[string]uint64{"b": 50, "a": 50}, "max/mean 1.00  a 50% b 50%"},
		{"skewed", map[string]uint64{"a": 60, "b": 20, "c": 20}, "max/mean 1.80  a 60% b 20% c 20%"},
		{"idle task left out", map[string]uint64{"a": 30, "b": 30, "gone": 0}, "max/mean 1.00  a 50% b 50%"},
		{"nothing served", map[string]uint64{"a": 0}, ""},
	} {
		if got := formatShares(tc.delta); got != tc.want {
			t.Errorf("%s: formatShares = %q, want %q", tc.name, got, tc.want)
		}
	}
}
