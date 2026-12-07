package runner

import (
	"testing"
	"time"
)

// The pause after a failed delivery doubles from RetryInterval up to RetryMaxInterval; it is random in the upper half
// of that value, so the runners do not come back all at once after an outage.
func TestRetryPauseDoublesUpToTheMaxWithJitter(t *testing.T) {
	s := &Runner{cfg: Config{RetryInterval: 100 * time.Millisecond, RetryMaxInterval: time.Second}}
	for _, c := range []struct {
		try int
		max time.Duration
	}{
		{1, 100 * time.Millisecond},
		{2, 200 * time.Millisecond},
		{4, 800 * time.Millisecond},
		{5, time.Second},
		{1_000, time.Second},
	} {
		for range 100 {
			if p := s.retryPause(c.try); p < c.max/2 || p > c.max {
				t.Fatalf("try %d: pause %v, want %v..%v", c.try, p, c.max/2, c.max)
			}
		}
	}
}

// A large RetryInterval does not overflow when doubled: the pause stays within the max.
func TestRetryPauseOfALargeIntervalDoesNotOverflow(t *testing.T) {
	s := &Runner{cfg: Config{RetryInterval: 48 * time.Hour, RetryMaxInterval: 1_000 * time.Hour}}
	for _, try := range []int{1, 2, 17, 1_000} {
		if p := s.retryPause(try); p < 24*time.Hour || p > 1_000*time.Hour {
			t.Fatalf("try %d: pause %v, want 24h..1000h", try, p)
		}
	}
}
