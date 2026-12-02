// Command balancer is an HTTP load balancer configured by a JSON file.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/neubauerlukas207-cell/go-balancer/internal/balancer"
	"github.com/neubauerlukas207-cell/go-balancer/internal/config"
)

func main() {
	configPath := flag.String("config", "balancer.json", "path to the JSON configuration")
	check := flag.Bool("check", false, "only validate the configuration and exit")
	verbose := flag.Bool("v", false, "debug logging")
	flag.Parse()

	level := slog.LevelInfo
	if *verbose {
		level = slog.LevelDebug
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))

	if err := run(*configPath, *check, logger); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run(path string, checkOnly bool, logger *slog.Logger) error {
	cfg, err := config.Load(path)
	if err != nil {
		return err
	}
	if checkOnly {
		fmt.Printf("configuration OK: %d backends, strategy %s\n", len(cfg.Backends), cfg.Strategy)
		return nil
	}
	lb, err := balancer.New(cfg, logger)
	if err != nil {
		return err
	}
	// SIGINT / SIGTERM start a graceful shutdown; a second signal kills the process.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		stop()
	}()
	return lb.Run(ctx)
}
