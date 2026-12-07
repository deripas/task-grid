package config

import (
	"strings"
	"testing"
	"time"
)

func required(t *testing.T) {
	t.Setenv("KIND", "echo")
	t.Setenv("HANDLER_METHOD", "/echo.v1.Echo/Echo")
}

func TestDefaults(t *testing.T) {
	required(t)
	c, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if c.Node.Address != "localhost:9090" || c.Node.KeepaliveTime != 10*time.Second || c.Node.KeepaliveTimeout != 5*time.Second ||
		c.Handler.KeepaliveTime != 30*time.Second || c.Handler.KeepaliveTimeout != 10*time.Second || c.Runner.Capacity != 8 || c.Runner.WorkerID == "" ||
		c.Runner.RetryInterval != time.Second || c.Runner.RetryMaxInterval != 30*time.Second ||
		c.Runner.BlobTimeout != time.Minute || c.Runner.DrainTimeout != time.Minute ||
		c.Handler.Target != "localhost:50051" || c.Handler.Timeout != 10*time.Minute ||
		c.Handler.MaxResponse != 100<<20 || c.Runner.InlineMax != 512<<10 ||
		c.Blob.Endpoint != "" || c.Blob.Bucket != "results" || c.Blob.Prefix != "" || c.Blob.Secure {
		t.Fatalf("defaults: %+v", c)
	}
}

func TestRequired(t *testing.T) {
	for _, name := range []string{"KIND", "HANDLER_METHOD"} {
		t.Run(name, func(t *testing.T) {
			required(t)
			t.Setenv(name, "")
			if _, err := Load(); err == nil || !strings.Contains(err.Error(), name) {
				t.Fatalf("err %v, want %s error", err, name)
			}
		})
	}
}

// 0 or negative interval - a loop without a pause; CAPACITY and MAX_RESPONSE must be positive; an inline result
// above 4MiB would not be accepted by the node.
func TestValuesValidated(t *testing.T) {
	cases := map[string][]string{
		"RETRY_INTERVAL":            {"0", "-1s", "soon"},
		"RETRY_MAX_INTERVAL":        {"0", "500ms"},
		"BLOB_TIMEOUT":              {"0", "x"},
		"NODE_FENCE_TRANSIT":        {"0", "14s"},
		"DRAIN_TIMEOUT":             {"0s"},
		"HANDLER_TIMEOUT":           {"-1m"},
		"NODE_KEEPALIVE_TIME":       {"0"},
		"HANDLER_KEEPALIVE_TIMEOUT": {"-1s"},
		"CAPACITY":                  {"0", "x", "10001"},
		"MAX_RESPONSE":              {"0", "-1", "4MB"},
		"INLINE_MAX":                {"5MiB", "x"},
		"BLOB_S3_SECURE":            {"maybe"},
	}
	for name, values := range cases {
		for _, v := range values {
			t.Run(name+"="+v, func(t *testing.T) {
				required(t)
				t.Setenv(name, v)
				if _, err := Load(); err == nil || !strings.Contains(err.Error(), name) {
					t.Fatalf("err %v, want %s error", err, name)
				}
			})
		}
	}
}

func TestSizes(t *testing.T) {
	required(t)
	t.Setenv("MAX_RESPONSE", "1GiB")
	t.Setenv("INLINE_MAX", "0")
	t.Setenv("BLOB_S3_ENDPOINT", "s3:8333")
	if c, err := Load(); err != nil || c.Handler.MaxResponse != 1<<30 || c.Runner.InlineMax != 0 {
		t.Fatalf("MAX_RESPONSE=1GiB, INLINE_MAX=0: %v, %v, %v", c.Handler.MaxResponse, c.Runner.InlineMax, err)
	}
}

func TestNoInlineNeedsBlobStorage(t *testing.T) {
	required(t)
	t.Setenv("INLINE_MAX", "0")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "BLOB_S3_ENDPOINT") {
		t.Fatalf("err %v, want BLOB_S3_ENDPOINT error", err)
	}
}

func TestInlineMaxAboveMaxResponse(t *testing.T) {
	required(t)
	t.Setenv("MAX_RESPONSE", "256KiB")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "INLINE_MAX") {
		t.Fatalf("err %v, want INLINE_MAX error", err)
	}
}

// An attempt must reach the runner within Fence.transit of the node or never: keepalive time (at least 10s, gRPC
// raises lower values) plus timeout must fit into it.
func TestKeepaliveFitsIntoTheTransitOfTheNode(t *testing.T) {
	cases := []struct {
		time, timeout, transit string
		ok                     bool
	}{
		{"10s", "5s", "15s", true},
		{"10s", "6s", "15s", false},
		{"1s", "5s", "15s", true}, // raised to 10s
		{"1s", "6s", "15s", false},
		{"20s", "5s", "30s", true},
	}
	for _, c := range cases {
		t.Run(c.time+"+"+c.timeout+"<="+c.transit, func(t *testing.T) {
			required(t)
			t.Setenv("NODE_KEEPALIVE_TIME", c.time)
			t.Setenv("NODE_KEEPALIVE_TIMEOUT", c.timeout)
			t.Setenv("NODE_FENCE_TRANSIT", c.transit)
			if _, err := Load(); (err == nil) != c.ok || (err != nil && !strings.Contains(err.Error(), "NODE_FENCE_TRANSIT")) {
				t.Fatalf("err %v, want ok %v", err, c.ok)
			}
		})
	}
}
