// Command echo is the handler of the worker stand: a gRPC server that answers any unary method with the request body
// after a delay chosen by the kind of the task (metadata x-meta-kind, set by runner). The answer does not
// matter, the time does: an attempt holds a slot of the runner while it runs.
//
// Each call of a task with a partition (x-meta-partition) is logged when it ends: INFO call partition=... task=...
// attempt=... start=... end=... (unix nanoseconds) cancelled=...; the calls of all the handlers of the stand, on one
// host clock, show whether two attempts of a partition ever ran at the same time.
//
// Settings (environment):
//
//	PORT    port to listen on, 50051
//	DELAYS  delay by kind: kind:min-max, comma separated, e.g. fast:300ms-500ms,slow:1s-5s; a kind not listed - none
package main

import (
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
)

func main() {
	if err := run(); err != nil {
		slog.Error("echo failed", "error", err)
		os.Exit(1)
	}
}

func run() error {
	delays, err := parseDelays(os.Getenv("DELAYS"))
	if err != nil {
		return err
	}
	port := os.Getenv("PORT")
	if port == "" {
		port = "50051"
	}
	listener, err := net.Listen("tcp", ":"+port)
	if err != nil {
		return err
	}
	server := grpc.NewServer(
		grpc.ForceServerCodec(rawCodec{}),
		grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error { return echo(stream, delays) }),
		// the runner pings every HANDLER_KEEPALIVE_TIME (30s), also without calls
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: 10 * time.Second, PermitWithoutStream: true}),
	)
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGTERM, syscall.SIGINT)
	go func() {
		<-stop
		slog.Info("echo stops: finishing the calls in progress")
		server.GracefulStop()
	}()
	slog.Info("echo listens", "port", port, "delays", delays)
	return server.Serve(listener)
}

// echo answers one call: the request body back after the delay of its kind.
func echo(stream grpc.ServerStream, delays Delays) error {
	start := time.Now()
	var body rawMessage
	if err := stream.RecvMsg(&body); err != nil {
		return err
	}
	md, _ := metadata.FromIncomingContext(stream.Context())
	cancelled := false
	defer func() {
		if partition := first(md, "x-meta-partition"); partition != "" {
			slog.Info("call", "partition", partition, "task", first(md, "x-task-id"), "attempt", first(md, "x-attempt"),
				"start", start.UnixNano(), "end", time.Now().UnixNano(), "cancelled", cancelled)
		}
	}()
	select {
	case <-time.After(delays.For(first(md, "x-meta-kind"), rand.Float64())):
	case <-stream.Context().Done():
		cancelled = true
		return stream.Context().Err()
	}
	return stream.SendMsg(&body)
}

// first - the first value of a metadata key; none - empty.
func first(md metadata.MD, key string) string {
	if values := md.Get(key); len(values) > 0 {
		return values[0]
	}
	return ""
}

// Delays is the delay range by kind.
type Delays map[string]Range

// Range is a delay drawn uniformly between Min and Max.
type Range struct {
	Min, Max time.Duration
}

// For gives the delay of a kind for a random number in [0, 1); a kind not listed - none.
func (d Delays) For(kind string, random float64) time.Duration {
	r, ok := d[kind]
	if !ok {
		return 0
	}
	return r.Min + time.Duration(random*float64(r.Max-r.Min))
}

func (r Range) String() string {
	return r.Min.String() + "-" + r.Max.String()
}

// parseDelays reads kind:min-max, comma separated.
func parseDelays(value string) (Delays, error) {
	delays := Delays{}
	for _, item := range strings.Split(value, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		kind, span, ok := strings.Cut(item, ":")
		if !ok || kind == "" {
			return nil, fmt.Errorf("DELAYS: %q is not kind:min-max", item)
		}
		low, high, ok := strings.Cut(span, "-")
		if !ok {
			return nil, fmt.Errorf("DELAYS: %q is not kind:min-max", item)
		}
		min, err := time.ParseDuration(low)
		if err != nil {
			return nil, fmt.Errorf("DELAYS: %q: %w", item, err)
		}
		max, err := time.ParseDuration(high)
		if err != nil {
			return nil, fmt.Errorf("DELAYS: %q: %w", item, err)
		}
		if min < 0 || max < min {
			return nil, fmt.Errorf("DELAYS: %q: want 0 <= min <= max", item)
		}
		delays[kind] = Range{Min: min, Max: max}
	}
	return delays, nil
}
