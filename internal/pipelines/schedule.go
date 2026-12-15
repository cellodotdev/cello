package pipelines

import (
	"fmt"
	"time"

	"github.com/robfig/cron/v3"
)

// nextRun returns the first time after `after` at which the cron expression fires.
func nextRun(schedule string, after time.Time) (time.Time, error) {
	s, err := cron.ParseStandard(schedule)
	if err != nil {
		return time.Time{}, fmt.Errorf("pipelines: schedule %q: %w", schedule, err)
	}
	next := s.Next(after.UTC())
	if next.IsZero() {
		return time.Time{}, fmt.Errorf("pipelines: schedule %q never fires", schedule)
	}
	return next, nil
}
