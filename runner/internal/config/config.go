// Package config reads the settings of the runner from the environment (see README) and lays them out into
// the settings of the packages: fields and their meaning live in runner.Config, handler.Config and blob.Config;
// here are only
// names of the variables, defaults and checks.
package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/deripas/task-grid/runner/internal/blob"
	"github.com/deripas/task-grid/runner/internal/handler"
	"github.com/deripas/task-grid/runner/internal/node"
	"github.com/deripas/task-grid/runner/internal/runner"
)

// Config - settings of the runner from the environment.
type Config struct {
	Node    node.Config
	Runner  runner.Config
	Handler handler.Config
	Blob    blob.Config // Endpoint empty - no blob storage
}

// maxInline - default limit of an inbound message of the Java gRPC server: a larger inline result would not be
// accepted by the node.
const maxInline = 4 << 20

// maxCapacity - the node refuses a session with more slots (RunnerHello.MAX_CAPACITY of task-grid-worker-remote).
const maxCapacity = 10_000

// minKeepaliveTime - gRPC raises a lower keepalive time to this.
const minKeepaliveTime = 10 * time.Second

// Load reads the settings from the environment; an error - an invalid value or a missing required one.
func Load() (Config, error) {
	host, _ := os.Hostname()
	c := Config{
		Node: node.Config{Address: env("NODE_ADDRESS", "localhost:9090")},
		Runner: runner.Config{
			WorkerID: env("WORKER_ID", host),
			Kind:     env("KIND", ""),
		},
		Handler: handler.Config{
			Target: env("HANDLER_TARGET", "localhost:50051"),
			Method: env("HANDLER_METHOD", ""),
		},
		Blob: blob.Config{
			Endpoint:  env("BLOB_S3_ENDPOINT", ""),
			Bucket:    env("BLOB_S3_BUCKET", "results"),
			AccessKey: env("BLOB_S3_ACCESS_KEY", ""),
			SecretKey: env("BLOB_S3_SECRET_KEY", ""),
			Region:    env("BLOB_S3_REGION", ""),
			Prefix:    env("BLOB_PREFIX", ""),
		},
	}
	if c.Runner.Kind == "" {
		return c, fmt.Errorf("KIND is required, e.g. fetch")
	}
	if c.Handler.Method == "" {
		return c, fmt.Errorf("HANDLER_METHOD is required, e.g. /crawler.fetcher.v1.Fetcher/Fetch")
	}
	if c.Runner.WorkerID == "" {
		return c, fmt.Errorf("WORKER_ID is required: hostname is not available")
	}
	var err error
	if c.Runner.Capacity, err = strconv.Atoi(env("CAPACITY", "8")); err != nil || c.Runner.Capacity < 1 ||
		c.Runner.Capacity > maxCapacity {
		return c, fmt.Errorf("CAPACITY: %q, want 1..%d", env("CAPACITY", ""), maxCapacity)
	}
	var transit time.Duration
	for _, d := range []struct {
		name, def string
		to        *time.Duration
	}{
		{"HANDLER_TIMEOUT", "10m", &c.Handler.Timeout},
		{"RETRY_INTERVAL", "1s", &c.Runner.RetryInterval},
		{"RETRY_MAX_INTERVAL", "30s", &c.Runner.RetryMaxInterval},
		{"BLOB_TIMEOUT", "1m", &c.Runner.BlobTimeout},
		{"DRAIN_TIMEOUT", "60s", &c.Runner.DrainTimeout},
		{"NODE_KEEPALIVE_TIME", "10s", &c.Node.KeepaliveTime},
		{"NODE_KEEPALIVE_TIMEOUT", "5s", &c.Node.KeepaliveTimeout},
		{"HANDLER_KEEPALIVE_TIME", "30s", &c.Handler.KeepaliveTime},
		{"HANDLER_KEEPALIVE_TIMEOUT", "10s", &c.Handler.KeepaliveTimeout},
		{"NODE_FENCE_TRANSIT", "15s", &transit},
	} {
		if *d.to, err = time.ParseDuration(env(d.name, d.def)); err != nil {
			return c, fmt.Errorf("%s: %w", d.name, err)
		}
		// 0 for a retry interval is a loop without a pause
		if *d.to <= 0 {
			return c, fmt.Errorf("%s: %v, want > 0", d.name, *d.to)
		}
	}
	if c.Runner.RetryMaxInterval < c.Runner.RetryInterval {
		return c, fmt.Errorf("RETRY_MAX_INTERVAL: %v, want >= RETRY_INTERVAL %v", c.Runner.RetryMaxInterval, c.Runner.RetryInterval)
	}
	// the node gives an attempt to another runner after Fence.transit plus its bounds: an attempt must reach the runner
	// within transit or never, and a connection without an answer to a ping is closed after time + timeout
	if found := max(c.Node.KeepaliveTime, minKeepaliveTime) + c.Node.KeepaliveTimeout; found > transit {
		return c, fmt.Errorf("NODE_KEEPALIVE_TIME + NODE_KEEPALIVE_TIMEOUT: %v (the time at least %v), want <= NODE_FENCE_TRANSIT %v "+
			"(Fence.transit of the node): an attempt could still arrive after the node gave it to another runner",
			found, minKeepaliveTime, transit)
	}
	if c.Handler.MaxResponse, err = parseSize(env("MAX_RESPONSE", "100MiB")); err != nil || c.Handler.MaxResponse == 0 {
		return c, fmt.Errorf("MAX_RESPONSE: %q, want > 0", env("MAX_RESPONSE", ""))
	}
	c.Runner.InlineMax, err = parseSize(env("INLINE_MAX", "512KiB"))
	if err != nil || c.Runner.InlineMax > maxInline || c.Runner.InlineMax > c.Handler.MaxResponse {
		return c, fmt.Errorf("INLINE_MAX: %q, want <= 4MiB and <= MAX_RESPONSE", env("INLINE_MAX", ""))
	}
	// 0 - every answer goes to blob storage: without it no answer would get through
	if c.Runner.InlineMax == 0 && c.Blob.Endpoint == "" {
		return c, errors.New("INLINE_MAX: 0 needs blob storage, BLOB_S3_ENDPOINT is not set")
	}
	if c.Blob.Secure, err = strconv.ParseBool(env("BLOB_S3_SECURE", "false")); err != nil {
		return c, fmt.Errorf("BLOB_S3_SECURE: %w", err)
	}
	return c, nil
}

// parseSize: "524288", "512KiB", "4MiB", "1GiB".
func parseSize(s string) (int, error) {
	mult := 1
	for suffix, m := range map[string]int{"KiB": 1 << 10, "MiB": 1 << 20, "GiB": 1 << 30} {
		if strings.HasSuffix(s, suffix) {
			s, mult = strings.TrimSuffix(s, suffix), m
			break
		}
	}
	n, err := strconv.Atoi(strings.TrimSpace(s))
	if err != nil || n < 0 {
		return 0, fmt.Errorf("bad size %q", s)
	}
	return n * mult, nil
}

func env(name, def string) string {
	if v := strings.TrimSpace(os.Getenv(name)); v != "" {
		return v
	}
	return def
}
