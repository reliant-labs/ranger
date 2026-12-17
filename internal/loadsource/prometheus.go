package loadsource

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/reliant-labs/ranger/internal/store"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

func init() { Register("prometheus", newPrometheus) }

const (
	defaultPromTaskLabel = "pod"
	// DefaultPrometheusTimeout is the query timeout when a job sets none. It
	// is short on purpose: jobspec.Validate refuses a timeout of lease_ttl/2
	// or more (a slow source must never starve lease renewal), and with the
	// default 10 s lease that leaves under 5 s.
	DefaultPrometheusTimeout = 3 * time.Second
	// maxPromBody bounds how much of a response is read.
	maxPromBody = 8 << 20
)

// prometheus runs a PromQL instant query yielding one value per task and
// spreads each value over the task's ranges by key-space width.
type prometheus struct {
	baseURL   string
	query     string
	taskLabel string
	timeout   time.Duration
	client    *http.Client
}

func newPrometheus(p Params, env Env) (Source, error) {
	if err := p.Check("url", "query", "task_label", "timeout"); err != nil {
		return nil, err
	}
	base, err := p.String("url", env.PrometheusURL)
	if err != nil {
		return nil, err
	}
	if base == "" {
		base = env.PrometheusURL
	}
	if base == "" {
		return nil, errors.New("no prometheus url: set parameter \"url\" or the server's prometheus_url")
	}
	u, err := url.Parse(base)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("parameter \"url\": %q is not an absolute http(s) URL", base)
	}
	if err := checkPromHost(u, env); err != nil {
		return nil, err
	}
	query, err := p.String("query", "")
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(query) == "" {
		return nil, errors.New("parameter \"query\" is required: a PromQL instant query returning one series per task")
	}
	label, err := p.String("task_label", defaultPromTaskLabel)
	if err != nil {
		return nil, err
	}
	if label == "" {
		label = defaultPromTaskLabel
	}
	timeout, err := p.Duration("timeout", DefaultPrometheusTimeout)
	if err != nil {
		return nil, err
	}
	if timeout <= 0 {
		return nil, fmt.Errorf("parameter \"timeout\": must be positive, got %v", timeout)
	}
	return &prometheus{
		baseURL:   strings.TrimRight(base, "/"),
		query:     query,
		taskLabel: label,
		timeout:   timeout,
		client:    env.HTTPClient,
	}, nil
}

// checkPromHost refuses a URL whose host is neither the server's configured
// Prometheus nor on the allow-list: a job spec is writable by more principals
// than the server config, and the query is made from the control plane's
// network position. The server's own URL (used when the job sets none) is
// always fine.
func checkPromHost(u *url.URL, env Env) error {
	if env.PrometheusURL != "" {
		if def, err := url.Parse(env.PrometheusURL); err == nil && strings.EqualFold(def.Host, u.Host) {
			return nil
		}
	}
	for _, h := range strings.Split(env.PrometheusAllowedHosts, ",") {
		h = strings.TrimSpace(h)
		if h != "" && (strings.EqualFold(h, u.Host) || strings.EqualFold(h, u.Hostname())) {
			return nil
		}
	}
	return fmt.Errorf("parameter \"url\": host %q is not the server's prometheus_url host and is not in prometheus_allowed_hosts", u.Host)
}

// Timeout is the longest one Load call may take.
func (s *prometheus) Timeout() time.Duration { return s.timeout }

// promResponse is the part of Prometheus's query API response read here.
type promResponse struct {
	Status    string `json:"status"`
	ErrorType string `json:"errorType"`
	Data      struct {
		ResultType string `json:"resultType"`
		Result     []struct {
			Metric map[string]string `json:"metric"`
			Value  [2]any            `json:"value"`
		} `json:"result"`
	} `json:"data"`
}

// Load queries Prometheus and attributes each live task's value to the
// ranges prev assigns it, in proportion to their width.
func (s *prometheus) Load(ctx context.Context, _ store.Job, tasks []store.Task, prev *keyspace.Assignment) ([]keyspace.RangeLoad, error) {
	if prev == nil {
		return nil, nil
	}
	if s.client == nil {
		return nil, errors.New("prometheus load source: no HTTP client configured")
	}
	values, err := s.fetch(ctx)
	if err != nil {
		return nil, err
	}
	live := make(map[string]struct{}, len(tasks))
	for _, t := range tasks {
		live[t.TaskID] = struct{}{}
	}
	// Iterate prev's tasks rather than the map of values so the output order
	// follows the assignment, not map iteration.
	var out []keyspace.RangeLoad
	for i := range prev.Ranges {
		for _, rep := range prev.Ranges[i].Replicas {
			id := string(rep.Task)
			v, ok := values[id]
			if _, isLive := live[id]; !ok || !isLive {
				continue
			}
			total := taskWidth(prev, rep.Task)
			if total == 0 {
				continue
			}
			r := prev.Range(i)
			out = append(out, keyspace.RangeLoad{Range: r, Load: v * float64(r.Width()) / total, Task: rep.Task})
		}
	}
	return out, nil
}

func taskWidth(a *keyspace.Assignment, id keyspace.TaskID) float64 {
	var total float64
	for _, i := range a.TaskRanges(id) {
		total += float64(a.Range(i).Width())
	}
	return total
}

// fetch runs the instant query and returns the summed value per task label.
func (s *prometheus) fetch(ctx context.Context) (map[string]float64, error) {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	q := url.Values{"query": {s.query}}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.baseURL+"/api/v1/query?"+q.Encode(), nil)
	if err != nil {
		return nil, fmt.Errorf("prometheus load source: build request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	resp, err := s.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("prometheus load source: query: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxPromBody))
	if err != nil {
		return nil, fmt.Errorf("prometheus load source: read response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		// The body is deliberately not quoted: it is whatever the host the
		// URL names chose to send, and errors reach logs and admin replies.
		return nil, fmt.Errorf("prometheus load source: HTTP %d%s", resp.StatusCode, errorTypeOf(body))
	}
	var pr promResponse
	if err := json.Unmarshal(body, &pr); err != nil {
		return nil, fmt.Errorf("prometheus load source: decode response: %w", err)
	}
	if pr.Status != "success" {
		return nil, fmt.Errorf("prometheus load source: status %q%s", pr.Status, errorTypeOf(body))
	}
	if pr.Data.ResultType != "vector" {
		return nil, fmt.Errorf("prometheus load source: result type %q, want \"vector\"; use an instant-vector query", pr.Data.ResultType)
	}
	values := make(map[string]float64, len(pr.Data.Result))
	for _, res := range pr.Data.Result {
		id, ok := res.Metric[s.taskLabel]
		if !ok {
			continue
		}
		str, ok := res.Value[1].(string)
		if !ok {
			continue
		}
		v, err := strconv.ParseFloat(str, 64)
		if err != nil || math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
			continue
		}
		values[id] += v
	}
	return values, nil
}

// errorTypeOf extracts Prometheus's errorType (a short fixed vocabulary:
// "bad_data", "timeout", ...) from an error body, as ": <type>", or "" when
// the body is not a Prometheus error. Nothing else of the body is returned.
func errorTypeOf(body []byte) string {
	var pr promResponse
	if json.Unmarshal(body, &pr) != nil || pr.ErrorType == "" || len(pr.ErrorType) > 32 {
		return ""
	}
	for _, c := range pr.ErrorType {
		if c != '_' && (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') {
			return ""
		}
	}
	return ": " + pr.ErrorType
}
