package loadreport_test

import (
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/internal/loadreport"
)

func TestValidateWindow(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	window := func(end time.Time, length time.Duration) *sharedv1.LoadReport {
		return &sharedv1.LoadReport{
			WindowStart: timestamppb.New(end.Add(-length)),
			WindowEnd:   timestamppb.New(end),
		}
	}
	for _, tc := range []struct {
		name string
		load *sharedv1.LoadReport
		ok   bool
	}{
		{"nil report", nil, true},
		{"a normal window", window(now, 5*time.Second), true},
		{"exactly the floor", window(now, loadreport.MinWindow), true},
		{"just below the floor", window(now, loadreport.MinWindow-time.Nanosecond), false},
		{"one millisecond", window(now, time.Millisecond), false},
		{"empty", window(now, 0), false},
		{"inverted", window(now, -time.Second), false},
		{"a little ahead", window(now.Add(time.Minute), time.Second), true},
		{"exactly the skew ahead", window(now.Add(loadreport.MaxFutureSkew), time.Second), true},
		{"just beyond the skew", window(now.Add(loadreport.MaxFutureSkew+time.Second), time.Second), false},
		{"an hour ahead", window(now.Add(time.Hour), time.Second), false},
		{"in the past", window(now.Add(-time.Hour), time.Second), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if err := loadreport.Validate(tc.load, 10, now); (err == nil) != tc.ok {
				t.Errorf("Validate = %v, want ok=%v", err, tc.ok)
			}
		})
	}
}
