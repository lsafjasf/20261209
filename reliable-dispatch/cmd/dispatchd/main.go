// dispatchd runs the reliable dispatch pipeline: ingest API + outbox
// relay + idempotent consumers, all backed by SQLite files in -dir.
package main

import (
	"context"
	"database/sql"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"reliable-dispatch/internal/broker"
	"reliable-dispatch/internal/consumer"
	"reliable-dispatch/internal/outbox"
	"reliable-dispatch/internal/relay"
	"reliable-dispatch/internal/server"
	"reliable-dispatch/internal/store"
)

func main() {
	dir := flag.String("dir", "data", "directory for the SQLite state files")
	addr := flag.String("addr", ":8080", "HTTP listen address")
	maxBacklog := flag.Int64("max-backlog", 1_000_000, "backpressure cap on un-drained messages (0 disables)")
	workers := flag.Int("workers", 4, "number of consumer workers")
	relayBatch := flag.Int("relay-batch", 5000, "relay batch size")
	consumerBatch := flag.Int("consumer-batch", 2000, "consumer batch size")
	flag.Parse()

	if err := os.MkdirAll(*dir, 0o755); err != nil {
		log.Fatal(err)
	}
	open := func(name string) *sql.DB {
		db, err := store.Open(filepath.Join(*dir, name))
		if err != nil {
			log.Fatalf("open %s: %v", name, err)
		}
		return db
	}
	outboxDB := open("outbox.db")
	brokerDB := open("broker.db")
	consumerDB := open("consumer.db")
	defer outboxDB.Close()
	defer brokerDB.Close()
	defer consumerDB.Close()

	ob, err := outbox.New(outboxDB)
	must(err)
	br, err := broker.New(brokerDB)
	must(err)
	cs, err := consumer.NewStore(consumerDB)
	must(err)

	srv := &server.Server{Outbox: ob, Broker: br, Store: cs, MaxBacklog: *maxBacklog}
	srv.ReconcileBacklog(context.Background())

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	r := &relay.Relay{
		Outbox:      ob,
		Broker:      br,
		BatchSize:   *relayBatch,
		OnPublished: srv.NotePublished,
	}
	go func() {
		if err := r.Run(ctx); err != nil && ctx.Err() == nil {
			log.Printf("relay exited: %v", err)
		}
	}()
	for i := 0; i < *workers; i++ {
		w := &consumer.Worker{Broker: br, Store: cs, BatchSize: *consumerBatch}
		go func() {
			if err := w.Run(ctx); err != nil && ctx.Err() == nil {
				log.Printf("consumer exited: %v", err)
			}
		}()
	}
	go func() { // reconcile the backpressure gauge every 5s
		for {
			select {
			case <-ctx.Done():
				return
			case <-time.After(5 * time.Second):
				srv.ReconcileBacklog(ctx)
			}
		}
	}()

	httpSrv := &http.Server{Addr: *addr, Handler: srv.Handler()}
	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		httpSrv.Shutdown(shutCtx)
	}()
	log.Printf("dispatchd listening on %s (state dir %s, max backlog %d)", *addr, *dir, *maxBacklog)
	if err := httpSrv.ListenAndServe(); err != http.ErrServerClosed {
		log.Fatal(err)
	}
}

func must(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
