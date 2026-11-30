package main

import (
	"container/list"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestCache(t *testing.T) {
	c := &cache{name: "a", max: 2, items: map[string]*list.Element{}, lru: list.New()}
	h := c.handler()
	do := func(method, path, body string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), method, path, strings.NewReader(body)))
		return w
	}
	if w := do(http.MethodGet, "/kv/k1", ""); w.Header().Get("X-Cache") != "miss" || w.Header().Get("X-Served-By") != "a" {
		t.Fatalf("first GET: %v", w.Header())
	}
	if w := do(http.MethodGet, "/kv/k1", ""); w.Header().Get("X-Cache") != "hit" || w.Body.String() != "value-of-k1" {
		t.Fatalf("second GET: %v %q", w.Header(), w.Body.String())
	}
	if w := do(http.MethodPut, "/kv/k2", "v2"); w.Code != http.StatusNoContent {
		t.Fatalf("PUT: %d", w.Code)
	}
	do(http.MethodGet, "/kv/k3", "") // evicts the least recently used, k1
	if w := do(http.MethodGet, "/kv/k1", ""); w.Header().Get("X-Cache") != "miss" {
		t.Fatal("k1 should have been evicted")
	}
	if c.requests.Load() != 5 || c.hits.Load() != 1 {
		t.Fatalf("requests %d hits %d", c.requests.Load(), c.hits.Load())
	}
}
