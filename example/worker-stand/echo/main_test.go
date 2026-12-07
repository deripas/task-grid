package main

import (
	"testing"
	"time"
)

func TestDelaysByKind(t *testing.T) {
	delays, err := parseDelays("fast:300ms-500ms, slow:1s-5s")
	if err != nil {
		t.Fatal(err)
	}
	if got := delays.For("fast", 0); got != 300*time.Millisecond {
		t.Errorf("fast at 0: %v", got)
	}
	if got := delays.For("fast", 0.5); got != 400*time.Millisecond {
		t.Errorf("fast at 0.5: %v", got)
	}
	if got := delays.For("slow", 0.25); got != 2*time.Second {
		t.Errorf("slow at 0.25: %v", got)
	}
	if got := delays.For("other", 0.5); got != 0 {
		t.Errorf("a kind not listed: %v", got)
	}
}

func TestNoDelays(t *testing.T) {
	delays, err := parseDelays("")
	if err != nil || len(delays) != 0 {
		t.Fatalf("empty: %v %v", delays, err)
	}
}

func TestBadDelays(t *testing.T) {
	for _, value := range []string{"fast", "fast:300ms", ":1s-2s", "fast:x-1s", "fast:2s-1s", "fast:-1s-1s"} {
		if _, err := parseDelays(value); err == nil {
			t.Errorf("%q: no error", value)
		}
	}
}
