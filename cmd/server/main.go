package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"framegate/server"
)

func main() {
	cfg := server.DefaultConfig()
	flag.StringVar(&cfg.Addr, "addr", "0.0.0.0:9000", "listen address")
	flag.IntVar(&cfg.MaxConnections, "max-conn", cfg.MaxConnections, "maximum concurrent connections")
	flag.IntVar(&cfg.MaxPayload, "max-payload", cfg.MaxPayload, "maximum frame payload in bytes")
	flag.DurationVar(&cfg.QueueTimeout, "queue-timeout", cfg.QueueTimeout, "admission queue timeout")
	flag.DurationVar(&cfg.IdleTimeout, "idle-timeout", cfg.IdleTimeout, "per-frame idle timeout")
	flag.DurationVar(&cfg.WriteTimeout, "write-timeout", cfg.WriteTimeout, "response write timeout")
	flag.Parse()

	srv, err := server.New(cfg)
	if err != nil {
		log.Fatalf("invalid config: %v", err)
	}

	errCh := make(chan error, 1)
	go func() { errCh <- srv.ListenAndServe() }()
	log.Printf("framegate listening on %s (max-conn=%d, worst-case per-conn=%d KiB)",
		cfg.Addr, cfg.MaxConnections, cfg.PerConnectionWorstCase()/1024)

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	select {
	case err := <-errCh:
		if err != nil {
			log.Fatalf("serve failed: %v", err)
		}
	case sig := <-sigCh:
		log.Printf("received %s, draining connections", sig)
	}

	ctx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		log.Printf("shutdown incomplete: %v", err)
	}
	snap := srv.Snapshot()
	log.Printf("stopped: active=%d accepted=%d rejected=%d incomplete=%d violations=%d idle-timeouts=%d",
		snap.ActiveConnections, snap.Connections.Accepted, snap.Connections.Rejected,
		snap.IncompleteFrames, snap.ProtocolViolations, snap.IdleTimeouts)
}
