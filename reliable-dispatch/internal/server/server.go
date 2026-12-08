// Package server exposes the producer-facing HTTP API with bounded
// backlog (backpressure): when the un-drained backlog exceeds the
// configured maximum, new submissions are rejected with 429 so the
// backlog can never grow without bound. Clients retry later; the
// messages they already got a success for are safe.
package server

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"sync/atomic"
	"time"

	"reliable-dispatch/internal/broker"
	"reliable-dispatch/internal/consumer"
	"reliable-dispatch/internal/outbox"
)

// Server is the ingest API.
type Server struct {
	Outbox     *outbox.Outbox
	Broker     *broker.Broker
	Store      *consumer.Store
	MaxBacklog int64 // hard cap on un-drained messages; 0 disables the cap

	backlog atomic.Int64 // cached gauge, reconciled with the DB
}

// NewID returns a random 128-bit hex message id.
func NewID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// ReconcileBacklog refreshes the cached backlog gauge from the DB.
// Run periodically to self-heal any drift in the in-process gauge.
func (s *Server) ReconcileBacklog(ctx context.Context) {
	n, err := s.Outbox.Backlog(ctx)
	if err == nil {
		s.backlog.Store(n)
	}
}

// NotePublished decrements the backlog gauge after relay progress.
func (s *Server) NotePublished(n int) {
	s.backlog.Add(-int64(n))
}

type submitRequest struct {
	ID      string          `json:"id,omitempty"`
	Payload json.RawMessage `json:"payload"`
}

// Handler returns the HTTP handler for the ingest API.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /messages", s.handleSubmit)
	mux.HandleFunc("GET /stats", s.handleStats)
	return mux
}

func (s *Server) handleSubmit(w http.ResponseWriter, r *http.Request) {
	var req submitRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid JSON body", http.StatusBadRequest)
		return
	}
	if len(req.Payload) == 0 {
		http.Error(w, "payload is required", http.StatusBadRequest)
		return
	}
	if s.MaxBacklog > 0 && s.backlog.Load() >= s.MaxBacklog {
		// Backpressure: bounded backlog beats unbounded growth.
		// The client must retry; nothing was accepted, nothing is lost.
		w.Header().Set("Retry-After", "1")
		http.Error(w, "backlog full, retry later", http.StatusTooManyRequests)
		return
	}
	id := req.ID
	if id == "" {
		id = NewID()
	}
	if err := s.Outbox.Submit(r.Context(), id, req.Payload); err != nil {
		http.Error(w, "store error", http.StatusInternalServerError)
		return
	}
	s.backlog.Add(1)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	json.NewEncoder(w).Encode(map[string]string{"id": id})
}

func (s *Server) handleStats(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	stats := map[string]int64{"backlog_gauge": s.backlog.Load()}
	if n, err := s.Outbox.Backlog(ctx); err == nil {
		stats["outbox_backlog"] = n
	}
	if s.Broker != nil {
		if n, err := s.Broker.Depth(ctx); err == nil {
			stats["broker_depth"] = n
		}
	}
	if s.Store != nil {
		if n, err := s.Store.Processed(ctx); err == nil {
			stats["processed"] = n
		}
		if n, err := s.Store.Effects(ctx); err == nil {
			stats["effects"] = n
		}
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(stats)
}
