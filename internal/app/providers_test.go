package app

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/reliant-labs/forge/pkg/serverkit"
)

// TestAPIEdgeHasNoCORS pins that the API listener answers no cross-origin
// request in any environment: development boots without a CORS factory, and
// a preflight from a browser origin gets no Access-Control-* headers.
func TestAPIEdgeHasNoCORS(t *testing.T) {
	for _, env := range []string{serverkit.EnvDevelopment, "production"} {
		t.Run(env, func(t *testing.T) {
			wrap, err := apiEdge().Wrap(serverkit.Config{Environment: env})
			if err != nil {
				t.Fatalf("Wrap: %v", err)
			}
			h := wrap(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusNoContent)
			}))
			req := httptest.NewRequestWithContext(t.Context(), http.MethodOptions, "/services.jobs.v1.JobsService/ListJobs", nil)
			req.Header.Set("Origin", "https://evil.example")
			req.Header.Set("Access-Control-Request-Method", http.MethodPost)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			for k := range rec.Header() {
				if strings.HasPrefix(k, "Access-Control-") {
					t.Errorf("%s: response carries %s=%q", env, k, rec.Header().Get(k))
				}
			}
		})
	}
}

// TestAPIEdgeRefusesCORSOrigins pins that configuring CORS origins on the
// API listener is a boot error rather than silently ignored.
func TestAPIEdgeRefusesCORSOrigins(t *testing.T) {
	_, err := apiEdge().Wrap(serverkit.Config{Environment: serverkit.EnvDevelopment, CORSOrigins: []string{"https://app.example"}})
	if err == nil {
		t.Fatal("Wrap accepted CORS origins on a NoCORS edge")
	}
}
