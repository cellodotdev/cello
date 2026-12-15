package pipelines

import (
	"testing"
	"time"
)

func TestNextRun(t *testing.T) {
	plus2 := time.FixedZone("plus2", 2*60*60)
	tests := []struct {
		name     string
		schedule string
		after    time.Time
		want     time.Time
		wantErr  bool
	}{
		{"mid interval", "*/3 * * * *", time.Date(2026, 12, 5, 12, 1, 30, 0, time.UTC), time.Date(2026, 12, 5, 12, 3, 0, 0, time.UTC), false},
		{"on a tick moves to the next", "*/3 * * * *", time.Date(2026, 12, 5, 12, 3, 0, 0, time.UTC), time.Date(2026, 12, 5, 12, 6, 0, 0, time.UTC), false},
		{"non-UTC instant", "*/3 * * * *", time.Date(2026, 12, 5, 14, 1, 30, 0, plus2), time.Date(2026, 12, 5, 12, 3, 0, 0, time.UTC), false},
		{"invalid", "nope", time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC), time.Time{}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := nextRun(tt.schedule, tt.after)
			if (err != nil) != tt.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tt.wantErr)
			}
			if !got.Equal(tt.want) {
				t.Fatalf("next = %v, want %v", got, tt.want)
			}
		})
	}
}
