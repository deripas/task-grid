// Package app assembles the runner: settings -> adapters (node, handler, blob) -> core (runner), stop signals.
// The only package that knows all the others.
package app

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/deripas/task-grid/runner/internal/blob"
	"github.com/deripas/task-grid/runner/internal/config"
	"github.com/deripas/task-grid/runner/internal/handler"
	"github.com/deripas/task-grid/runner/internal/node"
	"github.com/deripas/task-grid/runner/internal/runner"
)

// Run works until SIGTERM / Ctrl+C and returns the exit code of the process.
func Run() int {
	level := slog.LevelInfo
	if os.Getenv("LOG_LEVEL") == "debug" {
		level = slog.LevelDebug
	}
	log := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: level}))

	cfg, err := config.Load()
	if err != nil {
		log.Error("config", "err", err)
		return 2
	}
	h, err := handler.New(cfg.Handler)
	if err != nil {
		log.Error("handler client", "err", err)
		return 1
	}
	defer h.Close()
	nodes, err := node.NewPool(cfg.Node)
	if err != nil {
		log.Error("nodes", "err", err)
		return 2
	}

	// a nil *blob.Store in the interface would not be nil: the port stays unset without storage
	var blobs runner.Blobs
	if cfg.Blob.Endpoint != "" {
		if blobs, err = blob.New(cfg.Blob); err != nil {
			log.Error("blob storage client", "err", err)
			return 1
		}
	}

	s := runner.New(cfg.Runner, nodes, h, blobs, log)
	defer s.Close()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	log.Info("started", "node", cfg.Node.Address, "handler", cfg.Handler.Target, "method", cfg.Handler.Method,
		"inline_max", cfg.Runner.InlineMax, "blob", cfg.Blob.Endpoint, "bucket", cfg.Blob.Bucket, "prefix", cfg.Blob.Prefix)
	if err := s.Run(ctx); err != nil {
		// the orchestrator and monitoring must see that the stop was not clean: results are lost
		log.Error("stopped", "err", err)
		return 1
	}
	return 0
}
