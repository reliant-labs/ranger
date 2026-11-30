package extproc

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/reliant-labs/forge/pkg/observe"

	"github.com/reliant-labs/ranger/pkg/rangerclient"
)

// newJobChecker returns the default Options.CheckJob: one
// JobsService.GetJobStatus call (Connect's JSON protocol, so this package
// needs no second generated client), which every key that can follow a job
// may make. NotFound, PermissionDenied and Unauthenticated mean the route
// table or the key is wrong — no retry fixes them — and wrap
// ErrJobUnusable; anything else (the control plane unreachable, overloaded)
// is an ordinary error, and the Router keeps retrying in the background.
func newJobChecker(cfg rangerclient.Config) func(ctx context.Context, namespace, name string) error {
	hc := cfg.HTTPClient
	if hc == nil {
		hc = observe.NewHTTPClient(observe.HTTPClientOptions{Timeout: checkJobTimeout})
	}
	url := strings.TrimRight(cfg.Target, "/") + "/services.jobs.v1.JobsService/GetJobStatus"
	return func(ctx context.Context, namespace, name string) error {
		body, err := json.Marshal(map[string]any{"job": map[string]string{"namespace": namespace, "name": name}})
		if err != nil {
			return err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		if cfg.APIKey != "" {
			req.Header.Set(rangerclient.APIKeyHeader, cfg.APIKey)
		}
		resp, err := hc.Do(req)
		if err != nil {
			return fmt.Errorf("check job: %w", err)
		}
		defer func() { _ = resp.Body.Close() }()
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		if resp.StatusCode == http.StatusOK {
			return nil
		}
		var cerr struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		}
		_ = json.Unmarshal(b, &cerr)
		switch cerr.Code {
		case "not_found", "permission_denied", "unauthenticated":
			return fmt.Errorf("%w: %s: %s", ErrJobUnusable, cerr.Code, cerr.Message)
		}
		return fmt.Errorf("check job: HTTP %d %s", resp.StatusCode, strings.TrimSpace(string(b)))
	}
}
