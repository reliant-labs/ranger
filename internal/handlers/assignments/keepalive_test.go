package assignments

import (
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/reliant-labs/ranger/internal/config"
)

func TestKeepaliveInterval(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		cfg  *config.Config
		want time.Duration
	}{
		{"no ranger config", &config.Config{}, 15 * time.Second},
		{"unset interval", &config.Config{Ranger: &config.RangerConfig{}}, 15 * time.Second},
		{"zero interval", &config.Config{Ranger: &config.RangerConfig{WatchKeepaliveInterval: durationpb.New(0)}}, 15 * time.Second},
		{"configured", &config.Config{Ranger: &config.RangerConfig{WatchKeepaliveInterval: durationpb.New(3 * time.Second)}}, 3 * time.Second},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := NewTestAssignments(t, WithConfig(tc.cfg))
			if got := s.keepaliveInterval(); got != tc.want {
				t.Errorf("keepaliveInterval = %v, want %v", got, tc.want)
			}
		})
	}
}
