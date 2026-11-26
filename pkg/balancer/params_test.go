package balancer

import (
	"math"
	"strings"
	"testing"
)

func TestCheckParams(t *testing.T) {
	if err := CheckParams("b", Params{"x": 1.0}, "x", "y"); err != nil {
		t.Errorf("known param rejected: %v", err)
	}
	if err := CheckParams("b", nil, "x"); err != nil {
		t.Errorf("nil params rejected: %v", err)
	}
	err := CheckParams("b", Params{"zed": 1.0, "alpha": 2.0, "x": 1.0}, "y", "x")
	if err == nil {
		t.Fatal("want an error")
	}
	for _, want := range []string{`"b"`, "alpha, zed", "known: x, y"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q lacks %q", err, want)
		}
	}
}

func TestParamsFloatInt(t *testing.T) {
	p := Params{"f": 1.5, "i": 7.0, "s": "x", "nan": math.NaN(), "inf": math.Inf(1), "ninf": math.Inf(-1),
		"big": 1e15, "huge": 1e300, "edge": float64(1 << 53), "past": float64(1<<53) * 2, "neg": -3.0}
	if v, err := p.Float("f", 0); err != nil || v != 1.5 {
		t.Errorf("Float f = %v, %v", v, err)
	}
	if v, err := p.Float("absent", 9); err != nil || v != 9 {
		t.Errorf("Float default = %v, %v", v, err)
	}
	for _, k := range []string{"s", "nan", "inf", "ninf"} {
		if _, err := p.Float(k, 0); err == nil {
			t.Errorf("Float(%s) accepted", k)
		}
	}
	if v, err := p.Int("i", 0); err != nil || v != 7 {
		t.Errorf("Int i = %v, %v", v, err)
	}
	if v, err := p.Int("neg", 0); err != nil || v != -3 {
		t.Errorf("Int neg = %v, %v", v, err)
	}
	if v, err := p.Int("edge", 0); err != nil || v != 1<<53 {
		t.Errorf("Int 2^53 = %v, %v", v, err)
	}
	// Out of the exactly representable range, a float64-to-int conversion
	// would be implementation-defined; those are errors.
	for _, k := range []string{"f", "s", "nan", "inf", "huge", "past"} {
		if _, err := p.Int(k, 0); err == nil {
			t.Errorf("Int(%s) accepted", k)
		}
	}
	if v, err := p.Int("big", 0); err != nil || v != 1e15 {
		t.Errorf("Int 1e15 = %v, %v", v, err)
	}
}

func TestSliceLimit(t *testing.T) {
	tests := []struct{ perTask, n, max, want int }{
		{150, 1000, DefaultMaxTotalSlices, 150_000},
		{150, 2000, DefaultMaxTotalSlices, DefaultMaxTotalSlices},
		{MaxSlicesPerTask, 1_000_000, 1_000_000, 1_000_000},
		{math.MaxInt, 2, 1000, 1000},
		{math.MaxInt, math.MaxInt, 1000, 1000},
		{math.MaxInt / 2, 3, 1000, 1000},
		{1, math.MaxInt, 1000, 1000},
		{0, 5, 100, 0},
		{5, 0, 100, 0},
		{5, 5, 0, 0},
		{-1, 5, 100, 0},
	}
	for _, tt := range tests {
		if got := SliceLimit(tt.perTask, tt.n, tt.max); got != tt.want {
			t.Errorf("SliceLimit(%d, %d, %d) = %d, want %d", tt.perTask, tt.n, tt.max, got, tt.want)
		}
	}
}
