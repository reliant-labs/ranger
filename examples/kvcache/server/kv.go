package main

import (
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sync"

	"github.com/reliant-labs/ranger/pkg/keyspace"
	"github.com/reliant-labs/ranger/pkg/rangelet"
)

// OwnerHeader carries the address of the task that owns a key, on a 421
// response, when this task knows it.
const OwnerHeader = "X-Ranger-Owner"

// maxValueBytes bounds a PUT body; this is a demo cache, not a blob store.
const maxValueBytes = 1 << 20

// kv is the sharded cache: an in-memory map that serves only the keys its
// Rangelet says this task owns.
type kv struct {
	sl  *rangelet.Rangelet
	log *slog.Logger

	mu   sync.RWMutex
	data map[string][]byte
}

func newKV(sl *rangelet.Rangelet, log *slog.Logger) *kv {
	k := &kv{sl: sl, log: log, data: make(map[string][]byte)}
	sl.OnChange(k.onChange)
	return k
}

// onChange is the Rangelet's ownership-change callback. A cache must forget
// keys it no longer owns, or it would later serve stale values if the range
// came back; a range lost and regained is reported as released and acquired
// together for exactly that reason.
func (k *kv) onChange(acquired, released []keyspace.Range) {
	for _, r := range acquired {
		k.log.Info("acquired range", "range", r.String(), "share", fmt.Sprintf("%.2f%%", 100*r.Fraction()))
	}
	if len(released) == 0 {
		return
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	dropped := 0
	for key := range k.data {
		h := keyspace.HashString(key)
		for _, r := range released {
			if r.Contains(h) {
				delete(k.data, key)
				dropped++
				break
			}
		}
	}
	k.log.Info("released ranges", "ranges", len(released), "dropped_keys", dropped)
}

// Handler serves GET/PUT /kv/{key} and GET /stats.
func (k *kv) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /kv/{key...}", k.get)
	mux.HandleFunc("PUT /kv/{key...}", k.put)
	mux.HandleFunc("GET /stats", k.stats)
	return mux
}

// misdirected answers 421 Misdirected Request: this task does not own key.
// The owner hint comes from the assignment this task holds, which is as fresh
// as its own view of ownership; it may be absent or itself stale.
func (k *kv) misdirected(w http.ResponseWriter, key string) {
	for _, o := range k.sl.OwnerOfString(key) {
		if string(o.TaskID) != k.sl.TaskID() && o.Address != "" {
			w.Header().Set(OwnerHeader, o.Address)
			break
		}
	}
	http.Error(w, "this task does not own the key", http.StatusMisdirectedRequest)
}

// get and put take a Handle first, then act on the map only under k.mu and
// only if the Handle is still Continuous. onChange drops released keys under
// the same lock, so a request either finishes before the drop (and its write
// is dropped with the range) or sees the lost ownership and answers 421: a
// write can never land after the release callback ran.
func (k *kv) get(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	h := k.sl.HandleString(key)
	if !h.Owned() {
		k.misdirected(w, key)
		return
	}
	k.sl.RecordLoadString(key, 1)
	k.mu.RLock()
	if !h.Continuous() {
		k.mu.RUnlock()
		k.misdirected(w, key)
		return
	}
	v, ok := k.data[key]
	k.mu.RUnlock()
	if !ok {
		http.NotFound(w, r)
		return
	}
	_, _ = w.Write(v)
}

func (k *kv) put(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	h := k.sl.HandleString(key) // before the body is read: the body can be slow
	if !h.Owned() {
		k.misdirected(w, key)
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxValueBytes))
	if err != nil {
		http.Error(w, err.Error(), http.StatusRequestEntityTooLarge)
		return
	}
	k.sl.RecordLoadString(key, 1)
	k.mu.Lock()
	if !h.Continuous() {
		k.mu.Unlock()
		k.misdirected(w, key)
		return
	}
	k.data[key] = body
	k.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}

// stats reports this task's view: handy with curl while watching a rebalance.
func (k *kv) stats(w http.ResponseWriter, _ *http.Request) {
	k.mu.RLock()
	n := len(k.data)
	k.mu.RUnlock()
	var share float64
	for _, r := range k.sl.OwnedRanges() {
		share += r.Fraction()
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"task":       k.sl.TaskID(),
		"generation": k.sl.Generation(),
		"keys":       n,
		"owned":      share,
		"misrouted":  k.sl.Misrouted(),
	})
}
