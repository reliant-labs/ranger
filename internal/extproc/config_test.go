package extproc

import (
	"strings"
	"testing"
)

const validRoutes = `
jobs:
  - name: prod/kvcache
  - name: sessions
    prehashed: true
    hot_picker: rendezvous
routes:
  - name: kv
    job: prod/kvcache
    match: {path_prefix: /kv/, header: {name: X-Tenant, value: acme}}
    key:
      - header: X-Session-Id
      - path_regex: "^/kv/([^/?]+)"
      - path_segment: 1
      - query: key
    max_endpoints: 2
    on_missing_key: reject
  - name: sess
    job: default/sessions
    key: [{header: x-session}]
    record_load: false
`

func TestParseFile(t *testing.T) {
	f, err := ParseFile([]byte(validRoutes))
	if err != nil {
		t.Fatal(err)
	}
	if f.Jobs[1].Name != "default/sessions" {
		t.Errorf("job name not normalized: %q", f.Jobs[1].Name)
	}
	if f.Jobs[0].HotPicker != HotPickerRandom || f.Jobs[1].HotPicker != HotPickerRendezvous {
		t.Errorf("hot pickers = %q, %q; want the random default and rendezvous", f.Jobs[0].HotPicker, f.Jobs[1].HotPicker)
	}
	kv := f.Routes[0]
	if kv.Key[0].Header != "x-session-id" || kv.Match.Header.Name != "x-tenant" {
		t.Errorf("header names not lower-cased: %+v %+v", kv.Key[0], kv.Match.Header)
	}
	if kv.OnMissingKey != PolicyReject || kv.OnUnroutable != PolicyFallback || kv.MaxEndpoints != 2 {
		t.Errorf("route kv defaults wrong: %+v", kv)
	}
	if s := f.Routes[1]; s.MaxEndpoints != 1 || s.RecordLoad == nil || *s.RecordLoad {
		t.Errorf("route sess defaults wrong: %+v", s)
	}
	if _, err := ParseFile([]byte(`{"jobs":[{"name":"j"}],"routes":[{"name":"r","job":"j","key":[{"query":"k"}]}]}`)); err != nil {
		t.Errorf("JSON route table refused: %v", err)
	}
}

func TestParseFileErrors(t *testing.T) {
	cases := []struct{ name, yaml, want string }{
		{"bad hot picker", "jobs: [{name: j, hot_picker: uniform}]\nroutes: [{name: r, job: j, key: [{header: k}]}]", "hot_picker"},
		{"unknown field", "jobs: [{name: j}]\nroutes: [{name: r, job: j, key: [{header: k}], typo: 1}]", "unknown field"},
		{"no jobs", "routes: [{name: r, job: j, key: [{header: k}]}]", "at least one job"},
		{"no routes", "jobs: [{name: j}]", "at least one route"},
		{"duplicate job", "jobs: [{name: j}, {name: default/j}]\nroutes: [{name: r, job: j, key: [{header: k}]}]", "listed twice"},
		{"bad job name", "jobs: [{name: a/b/c}]\nroutes: [{name: r, job: a/b/c, key: [{header: k}]}]", "namespace/name"},
		{"route job unknown", "jobs: [{name: j}]\nroutes: [{name: r, job: other, key: [{header: k}]}]", "not in jobs"},
		{"route without name", "jobs: [{name: j}]\nroutes: [{job: j, key: [{header: k}]}]", "name is required"},
		{"duplicate route", "jobs: [{name: j}]\nroutes: [{name: r, job: j, key: [{header: k}]}, {name: r, job: j, key: [{header: k}]}]", "used twice"},
		{"no key", "jobs: [{name: j}]\nroutes: [{name: r, job: j}]", "key source"},
		{"two sources in one", "jobs: [{name: j}]\nroutes: [{name: r, job: j, key: [{header: k, query: q}]}]", "exactly one"},
		{"regex without group", "jobs: [{name: j}]\nroutes: [{name: r, job: j, key: [{path_regex: '^/kv/.*'}]}]", "capture group"},
		{"bad regex", "jobs: [{name: j}]\nroutes: [{name: r, job: j, key: [{path_regex: '('}]}]", "path_regex"},
		{"negative segment", "jobs: [{name: j}]\nroutes: [{name: r, job: j, key: [{path_segment: -1}]}]", "path_segment"},
		{"too many endpoints", "jobs: [{name: j}]\nroutes: [{name: r, job: j, key: [{header: k}], max_endpoints: 17}]", "max_endpoints"},
		{"bad policy", "jobs: [{name: j}]\nroutes: [{name: r, job: j, key: [{header: k}], on_unroutable: drop}]", "policy"},
		{"too many jobs", "max_jobs: 1\njobs: [{name: a}, {name: b}]\nroutes: [{name: r, job: a, key: [{header: k}]}]", "max_jobs"},
		{"max_jobs over limit", "max_jobs: 5000\njobs: [{name: a}]\nroutes: [{name: r, job: a, key: [{header: k}]}]", "max_jobs"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseFile([]byte(tc.yaml))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want one containing %q", err, tc.want)
			}
		})
	}
}
