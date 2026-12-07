package runner

import "time"

// SetNow replaces the clock of the bounds of attempts; before Run.
func SetNow(s *Runner, now func() time.Time) {
	s.now = now
}
