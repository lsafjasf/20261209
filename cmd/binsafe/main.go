package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"runtime"
	"syscall"
	"time"

	"binsafe/internal/server"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:8400", "listen address")
	maxConn := flag.Int("max-conn", 64, "maximum simultaneous connections")
	maxPerIP := flag.Int("max-conn-per-ip", 4, "maximum simultaneous connections per remote IP")
	frameBudget := flag.Int("frame-budget-mb", 64, "global frame-buffer budget in MiB")
	headerTimeout := flag.Duration("header-timeout", 5*time.Second, "deadline for a frame header / inter-frame idle gap")
	frameTimeout := flag.Duration("frame-timeout", 10*time.Second, "total deadline for one frame")
	flag.Parse()

	limits := server.DefaultLimits()
	limits.MaxConnections = *maxConn
	limits.MaxConnectionsPerIP = *maxPerIP
	limits.FrameBudgetBytes = (*frameBudget) << 20
	limits.HeaderTimeout = *headerTimeout
	limits.FrameTimeout = *frameTimeout

	srv, err := server.ListenAndServe(*addr, limits)
	if err != nil {
		log.Fatalf("listen: %v", err)
	}
	log.Printf("binsafe listening on %s (max-conn=%d budget=%dMiB goroutines=%d)",
		*addr, *maxConn, *frameBudget, runtime.NumGoroutine())

	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
	<-sigs
	if err := srv.Shutdown(); err != nil {
		log.Printf("shutdown: %v", err)
	}
	st := srv.Snapshot()
	fmt.Fprintf(os.Stderr, "stats: total=%d active=%d rejected=%d ok=%d bad=%d panics=%d budget-bytes=%d\n",
		st.TotalConnections, st.ActiveConnections, st.RejectedAdmission,
		st.FramesOK, st.FramesBad, st.PanicsRecovered, st.FrameBytesInUse)
}
