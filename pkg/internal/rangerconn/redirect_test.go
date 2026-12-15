package rangerconn_test

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	assignmentsv1 "github.com/reliant-labs/ranger/gen/services/assignments/v1"
	"github.com/reliant-labs/ranger/pkg/internal/rangerconn"
)

// TestDefaultClientNeverFollowsRedirects (L5): the API key travels in a
// header, and Go's client would copy it to a redirect target on the same
// domain (or, for a 307/308 to another host, would drop it, but a proxy or a
// compromised ingress is not something to rely on). The default client treats
// a redirect as the response; the server never redirects an RPC.
func TestDefaultClientNeverFollowsRedirects(t *testing.T) {
	for _, code := range []int{http.StatusMovedPermanently, http.StatusFound, http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			var mu sync.Mutex
			var seen []http.Header
			sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				seen = append(seen, r.Header.Clone())
				mu.Unlock()
				w.WriteHeader(http.StatusOK)
			}))
			defer sink.Close()
			redirector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				http.Redirect(w, r, sink.URL+r.URL.Path, code)
			}))
			defer redirector.Close()

			conn := rangerconn.New(rangerconn.Settings{Target: redirector.URL, APIKey: "fk_secret-key", Name: "web"})
			_, err := conn.Assignments.GetAssignment(t.Context(), &assignmentsv1.GetAssignmentRequest{Job: conn.Ref})
			if err == nil {
				t.Fatal("the call succeeded through a redirect")
			}
			mu.Lock()
			defer mu.Unlock()
			if len(seen) != 0 {
				t.Errorf("the redirect target received %d request(s), headers %v: the client followed the redirect", len(seen), seen)
			}
		})
	}
}

// A caller-supplied client is the caller's: it is used as given.
func TestSuppliedClientIsLeftAlone(t *testing.T) {
	var followed bool
	sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { followed = true }))
	defer sink.Close()
	redirector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, sink.URL+r.URL.Path, http.StatusTemporaryRedirect)
	}))
	defer redirector.Close()
	conn := rangerconn.New(rangerconn.Settings{Target: redirector.URL, HTTPClient: http.DefaultClient, Name: "web"})
	_, _ = conn.Assignments.GetAssignment(t.Context(), &assignmentsv1.GetAssignmentRequest{Job: conn.Ref})
	if !followed {
		t.Error("an HTTPClient the caller supplied had its redirect policy replaced")
	}
}
