package loadsource_test

import (
	"errors"
	"slices"
	"testing"

	"github.com/reliant-labs/ranger/internal/loadsource"
)

func TestNames(t *testing.T) {
	got := loadsource.Names()
	for _, want := range []string{"none", "prometheus", "slicelet"} {
		if !slices.Contains(got, want) {
			t.Errorf("Names() = %v, missing %q", got, want)
		}
	}
}

func TestNewDefaultAndUnknown(t *testing.T) {
	if _, err := loadsource.New("", nil, loadsource.Env{}); err != nil {
		t.Fatalf("New(\"\") = %v, want the slicelet default", err)
	}
	_, err := loadsource.New("bogus", nil, loadsource.Env{})
	if !errors.Is(err, loadsource.ErrUnknown) {
		t.Fatalf("New(bogus) err = %v, want ErrUnknown", err)
	}
}

func TestValidate(t *testing.T) {
	tests := []struct {
		name    string
		source  string
		params  loadsource.Params
		env     loadsource.Env
		wantErr bool
	}{
		{name: "none ok", source: "none"},
		{name: "none rejects params", source: "none", params: loadsource.Params{"x": 1.0}, wantErr: true},
		{name: "slicelet ok with zero env", source: "slicelet"},
		{name: "default source ok", source: ""},
		{name: "slicelet rejects params", source: "slicelet", params: loadsource.Params{"url": "http://p"}, wantErr: true},
		{name: "prometheus url from env", source: "prometheus", params: loadsource.Params{"query": "up"}, env: loadsource.Env{PrometheusURL: "http://p:9090"}},
		{name: "prometheus url from params", source: "prometheus", params: loadsource.Params{"query": "up", "url": "https://p"}, env: loadsource.Env{PrometheusAllowedHosts: "p"}},
		{name: "prometheus url from params, host not allowed", source: "prometheus", params: loadsource.Params{"query": "up", "url": "https://p"}, wantErr: true},
		{name: "prometheus full params", source: "prometheus", params: loadsource.Params{"query": "up", "url": "http://p", "task_label": "instance", "timeout": "3s"}, env: loadsource.Env{PrometheusAllowedHosts: "p"}},
		{name: "prometheus no url", source: "prometheus", params: loadsource.Params{"query": "up"}, wantErr: true},
		{name: "prometheus empty url param falls back to env", source: "prometheus", params: loadsource.Params{"query": "up", "url": ""}, env: loadsource.Env{PrometheusURL: "http://p"}},
		{name: "prometheus no query", source: "prometheus", env: loadsource.Env{PrometheusURL: "http://p"}, wantErr: true},
		{name: "prometheus blank query", source: "prometheus", params: loadsource.Params{"query": "  "}, env: loadsource.Env{PrometheusURL: "http://p"}, wantErr: true},
		{name: "prometheus relative url", source: "prometheus", params: loadsource.Params{"query": "up", "url": "p:9090/x"}, wantErr: true},
		{name: "prometheus ftp url", source: "prometheus", params: loadsource.Params{"query": "up", "url": "ftp://p"}, wantErr: true},
		{name: "prometheus unknown param", source: "prometheus", params: loadsource.Params{"query": "up", "bogus": "x"}, env: loadsource.Env{PrometheusURL: "http://p"}, wantErr: true},
		{name: "prometheus bad timeout", source: "prometheus", params: loadsource.Params{"query": "up", "timeout": "soon"}, env: loadsource.Env{PrometheusURL: "http://p"}, wantErr: true},
		{name: "prometheus zero timeout", source: "prometheus", params: loadsource.Params{"query": "up", "timeout": "0s"}, env: loadsource.Env{PrometheusURL: "http://p"}, wantErr: true},
		{name: "prometheus non-string query", source: "prometheus", params: loadsource.Params{"query": 5.0}, env: loadsource.Env{PrometheusURL: "http://p"}, wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := loadsource.Validate(tc.source, tc.params, tc.env)
			if (err != nil) != tc.wantErr {
				t.Fatalf("Validate() err = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}
