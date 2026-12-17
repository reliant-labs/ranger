package loadsource_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/reliant-labs/ranger/internal/loadsource"
	"github.com/reliant-labs/ranger/internal/store"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

const quarter = keyspace.Size / 4

// testAssignment: s0=[0,¼) a, s1=[¼,½) b, s2=[½,Size) a — a holds ¾ of the
// key space in two ranges, b holds ¼.
func testAssignment() *keyspace.Assignment {
	return &keyspace.Assignment{
		Tasks: map[keyspace.TaskID]keyspace.Task{"a": {ID: "a"}, "b": {ID: "b"}},
		Ranges: []keyspace.RangeAssignment{
			{Start: 0, Replicas: []keyspace.Replica{{Task: "a"}}},
			{Start: quarter, Replicas: []keyspace.Replica{{Task: "b"}}},
			{Start: 2 * quarter, Replicas: []keyspace.Replica{{Task: "a"}}},
		},
	}
}

func vector(series ...string) string {
	return `{"status":"success","data":{"resultType":"vector","result":[` + strings.Join(series, ",") + `]}}`
}

func sample(label, task, value string) string {
	return fmt.Sprintf(`{"metric":{%q:%q},"value":[1700000000.5,%q]}`, label, task, value)
}

func promServer(t *testing.T, status int, body string, gotQuery *string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/query" {
			t.Errorf("path = %q, want /api/v1/query", r.URL.Path)
		}
		if gotQuery != nil {
			*gotQuery = r.URL.Query().Get("query")
		}
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	return srv
}

func promLoad(t *testing.T, srv *httptest.Server, params loadsource.Params, tasks []store.Task, prev *keyspace.Assignment) ([]keyspace.RangeLoad, error) {
	t.Helper()
	if params == nil {
		params = loadsource.Params{}
	}
	if _, ok := params["query"]; !ok {
		params["query"] = "sum by (pod) (rate(requests_total[1m]))"
	}
	src, err := loadsource.New("prometheus", params, loadsource.Env{PrometheusURL: srv.URL, HTTPClient: srv.Client()})
	if err != nil {
		t.Fatal(err)
	}
	return src.Load(context.Background(), store.Job{ID: "j"}, tasks, prev)
}

func TestPrometheusDistribution(t *testing.T) {
	r := func(start, end uint64) keyspace.Range { return keyspace.Range{Start: start, End: end} }
	tests := []struct {
		name   string
		params loadsource.Params
		body   string
		tasks  []store.Task
		prev   *keyspace.Assignment
		want   []keyspace.RangeLoad
	}{
		{
			name:  "width-proportional over each task's ranges",
			body:  vector(sample("pod", "a", "30"), sample("pod", "b", "8")),
			tasks: liveTasks("a", "b"),
			prev:  testAssignment(),
			want: []keyspace.RangeLoad{
				{Range: r(0, quarter), Load: 10, Task: "a"},
				{Range: r(quarter, 2*quarter), Load: 8, Task: "b"},
				{Range: r(2*quarter, keyspace.Size), Load: 20, Task: "a"},
			},
		},
		{
			name:   "custom task label",
			params: loadsource.Params{"task_label": "instance"},
			body:   vector(sample("instance", "b", "4"), sample("pod", "a", "99")),
			tasks:  liveTasks("a", "b"),
			prev:   testAssignment(),
			want:   []keyspace.RangeLoad{{Range: r(quarter, 2*quarter), Load: 4, Task: "b"}},
		},
		{
			name:  "unknown and non-live tasks are ignored",
			body:  vector(sample("pod", "ghost", "50"), sample("pod", "a", "6")),
			tasks: liveTasks("a"),
			prev:  testAssignment(),
			want: []keyspace.RangeLoad{
				{Range: r(0, quarter), Load: 2, Task: "a"},
				{Range: r(2*quarter, keyspace.Size), Load: 4, Task: "a"},
			},
		},
		{
			name:  "task in prev but not live is ignored",
			body:  vector(sample("pod", "a", "6"), sample("pod", "b", "7")),
			tasks: liveTasks("b"),
			prev:  testAssignment(),
			want:  []keyspace.RangeLoad{{Range: r(quarter, 2*quarter), Load: 7, Task: "b"}},
		},
		{
			name: "NaN, Inf, negative and malformed values are ignored; duplicates sum",
			body: vector(
				sample("pod", "a", "NaN"), sample("pod", "a", "+Inf"), sample("pod", "a", "-3"), sample("pod", "a", "x"),
				sample("pod", "b", "1"), sample("pod", "b", "2.5"),
				`{"metric":{"other":"a"},"value":[1,"5"]}`,
			),
			tasks: liveTasks("a", "b"),
			prev:  testAssignment(),
			want:  []keyspace.RangeLoad{{Range: r(quarter, 2*quarter), Load: 3.5, Task: "b"}},
		},
		{
			name:  "no series",
			body:  vector(),
			tasks: liveTasks("a"),
			prev:  testAssignment(),
		},
		{
			name:  "replicated range: each replica adds its share on the same range",
			body:  vector(sample("pod", "a", "10"), sample("pod", "b", "6")),
			tasks: liveTasks("a", "b"),
			prev: &keyspace.Assignment{
				Tasks: map[keyspace.TaskID]keyspace.Task{"a": {ID: "a"}, "b": {ID: "b"}},
				Ranges: []keyspace.RangeAssignment{
					{Start: 0, Replicas: []keyspace.Replica{{Task: "a"}, {Task: "b"}}},
					{Start: 2 * quarter, Replicas: []keyspace.Replica{{Task: "a"}}},
				},
			},
			// a holds both ranges (half each): 5+5. b holds only the first: 6.
			want: []keyspace.RangeLoad{
				{Range: r(0, 2*quarter), Load: 5, Task: "a"},
				{Range: r(0, 2*quarter), Load: 6, Task: "b"},
				{Range: r(2*quarter, keyspace.Size), Load: 5, Task: "a"},
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv := promServer(t, http.StatusOK, tc.body, nil)
			got, err := promLoad(t, srv, tc.params, tc.tasks, tc.prev)
			if err != nil {
				t.Fatal(err)
			}
			sameLoads(t, got, tc.want)
		})
	}
}

func TestPrometheusSumsToTaskValue(t *testing.T) {
	srv := promServer(t, http.StatusOK, vector(sample("pod", "a", "30"), sample("pod", "b", "8")), nil)
	got, err := promLoad(t, srv, nil, liveTasks("a", "b"), testAssignment())
	if err != nil {
		t.Fatal(err)
	}
	sums := map[string]float64{}
	prev := testAssignment()
	for _, rl := range got {
		for _, rep := range prev.Lookup(keyspace.Key(rl.Range.Start)) {
			sums[string(rep.Task)] += rl.Load
		}
	}
	if d := sums["a"] - 30; d > 1e-9 || d < -1e-9 {
		t.Errorf("a total = %v, want 30", sums["a"])
	}
	if d := sums["b"] - 8; d > 1e-9 || d < -1e-9 {
		t.Errorf("b total = %v, want 8", sums["b"])
	}
}

func TestPrometheusQueryArrives(t *testing.T) {
	const q = `sum by (pod) (rate(http_requests_total{job="api"}[1m])) / 2`
	var got string
	srv := promServer(t, http.StatusOK, vector(), &got)
	if _, err := promLoad(t, srv, loadsource.Params{"query": q}, liveTasks("a"), testAssignment()); err != nil {
		t.Fatal(err)
	}
	if got != q {
		t.Fatalf("query = %q, want %q", got, q)
	}
}

func TestPrometheusPrevNil(t *testing.T) {
	// A client-less source never reaches the network when there is nothing
	// to attribute to.
	src, err := loadsource.New("prometheus", loadsource.Params{"query": "up", "url": "http://p"}, loadsource.Env{PrometheusAllowedHosts: "p"})
	if err != nil {
		t.Fatal(err)
	}
	got, err := src.Load(context.Background(), store.Job{}, liveTasks("a"), nil)
	if err != nil || got != nil {
		t.Fatalf("Load = %v, %v; want nil, nil", got, err)
	}
}

func TestPrometheusNilClient(t *testing.T) {
	src, err := loadsource.New("prometheus", loadsource.Params{"query": "up", "url": "http://p"}, loadsource.Env{PrometheusAllowedHosts: "p"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := src.Load(context.Background(), store.Job{}, liveTasks("a"), testAssignment()); err == nil {
		t.Fatal("Load without an HTTP client succeeded")
	}
}

func TestPrometheusErrors(t *testing.T) {
	tests := []struct {
		name    string
		status  int
		body    string
		wantErr []string
		noErr   []string // must NOT appear: response bodies are never echoed
	}{
		{
			name:    "error status carries only prometheus's errorType",
			status:  http.StatusOK,
			body:    `{"status":"error","errorType":"bad_data","error":"parse error at char 3"}`,
			wantErr: []string{"bad_data"},
			noErr:   []string{"parse error at char 3"},
		},
		{
			name:    "non-vector result",
			status:  http.StatusOK,
			body:    `{"status":"success","data":{"resultType":"matrix","result":[]}}`,
			wantErr: []string{"matrix", "vector"},
		},
		{
			name:    "non-2xx",
			status:  http.StatusBadGateway,
			body:    "upstream down",
			wantErr: []string{"502"},
			noErr:   []string{"upstream down"},
		},
		{
			name:    "non-2xx snippet is bounded",
			status:  http.StatusInternalServerError,
			body:    strings.Repeat("x", 5000),
			wantErr: []string{"500"},
		},
		{
			name:    "malformed JSON",
			status:  http.StatusOK,
			body:    `{"status":"succ`,
			wantErr: []string{"decode"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv := promServer(t, tc.status, tc.body, nil)
			_, err := promLoad(t, srv, nil, liveTasks("a"), testAssignment())
			if err == nil {
				t.Fatal("Load succeeded, want an error")
			}
			for _, w := range tc.wantErr {
				if !strings.Contains(err.Error(), w) {
					t.Errorf("error %q does not mention %q", err, w)
				}
			}
			for _, w := range tc.noErr {
				if strings.Contains(err.Error(), w) {
					t.Errorf("error %q echoes response text %q", err, w)
				}
			}
			if len(err.Error()) > 200 {
				t.Errorf("error is %d bytes; the response body is being echoed", len(err.Error()))
			}
		})
	}
}

func TestPrometheusTimeout(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	t.Cleanup(func() { close(release); srv.Close() })
	_, err := promLoad(t, srv, loadsource.Params{"timeout": "50ms"}, liveTasks("a"), testAssignment())
	if err == nil {
		t.Fatal("Load against a hung server succeeded")
	}
}

func TestPrometheusHostAllowList(t *testing.T) {
	tests := []struct {
		name    string
		url     string
		env     loadsource.Env
		wantErr bool
	}{
		{"server's own host", "http://prom:9090/x", loadsource.Env{PrometheusURL: "http://prom:9090"}, false},
		{"server's host, case-insensitive", "http://PROM:9090", loadsource.Env{PrometheusURL: "http://prom:9090"}, false},
		{"same host, other port", "http://prom:1234", loadsource.Env{PrometheusURL: "http://prom:9090"}, true},
		{"metadata endpoint", "http://169.254.169.254/latest", loadsource.Env{PrometheusURL: "http://prom:9090"}, true},
		{"no server url, no list", "http://anything", loadsource.Env{}, true},
		{"listed host:port", "http://other:9090", loadsource.Env{PrometheusURL: "http://prom:9090", PrometheusAllowedHosts: "x, other:9090"}, false},
		{"listed bare host any port", "http://other:1", loadsource.Env{PrometheusAllowedHosts: "other"}, false},
		{"list entry for another host", "http://evil", loadsource.Env{PrometheusAllowedHosts: "other,another"}, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := loadsource.Validate("prometheus", loadsource.Params{"query": "up", "url": tc.url}, tc.env)
			if (err != nil) != tc.wantErr {
				t.Fatalf("Validate() err = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}

func TestPrometheusTimeouter(t *testing.T) {
	for _, tc := range []struct {
		params loadsource.Params
		want   time.Duration
	}{
		{nil, loadsource.DefaultPrometheusTimeout},
		{loadsource.Params{"timeout": "1500ms"}, 1500 * time.Millisecond},
	} {
		p := loadsource.Params{"query": "up"}
		for k, v := range tc.params {
			p[k] = v
		}
		src, err := loadsource.New("prometheus", p, loadsource.Env{PrometheusURL: "http://p"})
		if err != nil {
			t.Fatal(err)
		}
		to, ok := src.(loadsource.Timeouter)
		if !ok || to.Timeout() != tc.want {
			t.Errorf("Timeout() = %v (ok=%v), want %v", to, ok, tc.want)
		}
	}
}
