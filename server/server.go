package server

import (
	"context"
	"errors"
	"io"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"framegate/server/connmgr"
	"framegate/server/frame"
)

// Hard budgets taken from the delivery requirements.
const (
	PerConnectionBudget = 256 * 1024
	TotalMemoryBudget   = 1 << 30
	// fixedOverhead covers per-connection bookkeeping that is not a byte
	// buffer: tracked map entry, deadline state, goroutine stack headroom.
	fixedOverhead = 8 * 1024
)

// Handler processes one complete request frame and returns the response body.
// It must not retain payload after returning; the buffer is pooled.
type Handler interface {
	ServeRequest(ctx context.Context, payload []byte) ([]byte, error)
}

// HandlerFunc adapts a plain function to Handler.
type HandlerFunc func(ctx context.Context, payload []byte) ([]byte, error)

func (f HandlerFunc) ServeRequest(ctx context.Context, payload []byte) ([]byte, error) {
	return f(ctx, payload)
}

// EchoHandler is the default handler: a valid request gets its payload back.
func EchoHandler(_ context.Context, payload []byte) ([]byte, error) {
	return payload, nil
}

// Config holds all tunables. Zero values are replaced by DefaultConfig.
type Config struct {
	Addr            string
	MaxConnections  int
	MaxPayload      int
	QueueTimeout    time.Duration
	IdleTimeout     time.Duration
	WriteTimeout    time.Duration
	ShutdownTimeout time.Duration
	ReadBufferSize  int
	WriteBufferSize int
	Handler         Handler
}

// DefaultConfig matches the 10k-connection / 256 KiB-per-conn / 1s-queue
// delivery targets.
func DefaultConfig() Config {
	return Config{
		Addr:            ":",
		MaxConnections:  10000,
		MaxPayload:      frame.MaxPayload,
		QueueTimeout:    time.Second,
		IdleTimeout:     30 * time.Second,
		WriteTimeout:    5 * time.Second,
		ShutdownTimeout: 10 * time.Second,
		ReadBufferSize:  4 * 1024,
		WriteBufferSize: 4 * 1024,
		Handler:         HandlerFunc(EchoHandler),
	}
}

// PerConnectionWorstCase is the upper bound of Go-heap bytes one connection
// can hold: two I/O buffers plus one pooled frame buffer plus bookkeeping.
func (c Config) PerConnectionWorstCase() int {
	return c.ReadBufferSize + c.WriteBufferSize + c.MaxPayload + fixedOverhead
}

func (c Config) validate() error {
	if c.MaxConnections <= 0 {
		return errors.New("server: MaxConnections must be positive")
	}
	if c.MaxPayload <= 0 {
		return errors.New("server: MaxPayload must be positive")
	}
	if c.ReadBufferSize <= 0 || c.WriteBufferSize <= 0 {
		return errors.New("server: buffer sizes must be positive")
	}
	if c.QueueTimeout <= 0 || c.IdleTimeout <= 0 || c.WriteTimeout <= 0 {
		return errors.New("server: timeouts must be positive")
	}
	if worst := c.PerConnectionWorstCase(); worst > PerConnectionBudget {
		return errors.New("server: per-connection worst case exceeds 256 KiB budget")
	}
	if uint64(c.MaxConnections)*uint64(c.PerConnectionWorstCase()) > TotalMemoryBudget {
		return errors.New("server: total worst-case memory exceeds 1 GiB budget")
	}
	return nil
}

// Metrics is the set of atomic operational counters.
type Metrics struct {
	RequestsCompleted  atomic.Int64
	IncompleteFrames   atomic.Int64
	ProtocolViolations atomic.Int64
	IdleTimeouts       atomic.Int64
	ActiveConnections  atomic.Int64
}

// Server is a framed TCP gateway.
type Server struct {
	cfg     Config
	manager *connmgr.Manager
	pool    *frame.Pool
	metrics Metrics

	listener net.Listener
	baseCtx  context.Context
	cancel   context.CancelFunc
	wg       sync.WaitGroup

	closeOnce sync.Once
	startMu   sync.Mutex
	started   bool
}

// New validates cfg and constructs a server.
func New(cfg Config) (*Server, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Server{
		cfg:     cfg,
		manager: connmgr.New(cfg.MaxConnections),
		pool:    frame.NewPool(cfg.MaxPayload),
		baseCtx: ctx,
		cancel:  cancel,
	}, nil
}

// ListenAndServe binds the listener and runs the accept loop.
func (s *Server) ListenAndServe() error {
	ln, err := net.Listen("tcp", s.cfg.Addr)
	if err != nil {
		return err
	}
	return s.Serve(ln)
}

// Bind binds the configured address without serving, so Addr is available
// before the accept loop starts.
func (s *Server) Bind() (net.Listener, error) {
	s.startMu.Lock()
	defer s.startMu.Unlock()
	if s.started {
		return nil, errors.New("server: already started")
	}
	ln, err := net.Listen("tcp", s.cfg.Addr)
	if err != nil {
		return nil, err
	}
	s.listener = ln
	return ln, nil
}

// Serve runs the accept loop on an already-bound listener.
func (s *Server) Serve(ln net.Listener) error {
	s.startMu.Lock()
	if s.started {
		s.startMu.Unlock()
		return errors.New("server: already started")
	}
	if s.listener == nil {
		s.listener = ln
	}
	s.started = true
	s.startMu.Unlock()
	return s.acceptLoop(ln)
}

// Addr reports the bound address after ListenAndServe.
func (s *Server) Addr() net.Addr {
	s.startMu.Lock()
	defer s.startMu.Unlock()
	if s.listener == nil {
		return nil
	}
	return s.listener.Addr()
}

func (s *Server) acceptLoop(ln net.Listener) error {
	for {
		conn, err := ln.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return nil
			}
			// Transient accept failures: back off briefly and continue.
			if isTemporary(err) {
				time.Sleep(5 * time.Millisecond)
				continue
			}
			return err
		}
		// New connections may queue up to QueueTimeout when at capacity;
		// a rejected connection is closed immediately, never half-tracked.
		if err := s.manager.Acquire(s.cfg.QueueTimeout); err != nil {
			_ = conn.Close()
			continue
		}
		s.wg.Add(1)
		go s.serveConn(conn)
	}
}

func isTemporary(err error) bool {
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

func (s *Server) serveConn(conn net.Conn) {
	id := s.manager.Track(conn)
	s.metrics.ActiveConnections.Add(1)
	defer func() {
		s.manager.Release(id)
		s.metrics.ActiveConnections.Add(-1)
		_ = conn.Close()
		s.wg.Done()
	}()

	reader := newBufioReader(conn, s.cfg.ReadBufferSize)
	writer := newBufioWriter(conn, s.cfg.WriteBufferSize)

	for s.baseCtx.Err() == nil {
		// One deadline covers the full frame so a client trickling a
		// half-frame cannot hold its slot past IdleTimeout.
		_ = conn.SetReadDeadline(time.Now().Add(s.cfg.IdleTimeout))
		length, err := frame.ReadHeader(reader, uint32(s.cfg.MaxPayload))
		if err != nil {
			s.classifyReadError(err)
			return
		}

		payload := s.pool.Get(int(length))
		err = frame.ReadBody(reader, payload)
		if err != nil {
			s.pool.Put(payload)
			// A truncated body is never dispatched as a request; keep the
			// idle-timeout signal distinct from a peer disconnect.
			if isDeadlineExceeded(err) {
				s.metrics.IdleTimeouts.Add(1)
			} else {
				s.metrics.IncompleteFrames.Add(1)
			}
			return
		}

		response, err := s.cfg.Handler.ServeRequest(s.baseCtx, payload)
		s.pool.Put(payload)
		if err != nil {
			return
		}

		_ = conn.SetWriteDeadline(time.Now().Add(s.cfg.WriteTimeout))
		if err := frame.Write(writer, response); err != nil {
			return
		}
		if err := writer.Flush(); err != nil {
			return
		}
		s.metrics.RequestsCompleted.Add(1)
	}
}

func (s *Server) classifyReadError(err error) {
	switch {
	case errors.Is(err, frame.ErrEmptyFrame), errors.Is(err, frame.ErrOversizedFrame):
		s.metrics.ProtocolViolations.Add(1)
	case isDeadlineExceeded(err):
		s.metrics.IdleTimeouts.Add(1)
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		s.metrics.IncompleteFrames.Add(1)
	}
}

func isDeadlineExceeded(err error) bool {
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

// Shutdown stops accepting, force-closes tracked connections so every blocked
// read/write unblocks, and waits for all serve goroutines to finish cleanup.
func (s *Server) Shutdown(ctx context.Context) error {
	s.closeOnce.Do(func() {
		if s.listener != nil {
			_ = s.listener.Close()
		}
		s.manager.CloseAll()
		s.cancel()
	})
	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Snapshot returns counters and the manager view together.
func (s *Server) Snapshot() MetricsSnapshot {
	return MetricsSnapshot{
		RequestsCompleted:  s.metrics.RequestsCompleted.Load(),
		IncompleteFrames:   s.metrics.IncompleteFrames.Load(),
		ProtocolViolations: s.metrics.ProtocolViolations.Load(),
		IdleTimeouts:       s.metrics.IdleTimeouts.Load(),
		ActiveConnections:  s.metrics.ActiveConnections.Load(),
		Connections:        s.manager.Snapshot(),
	}
}

// Goroutines reports the current process-wide goroutine count. It is exposed
// for leak checks: after every connection closes, the serve-goroutine total
// must return to the pre-connection baseline.
func (s *Server) Goroutines() int {
	return runtime.NumGoroutine()
}

// MetricsSnapshot is a consistent point-in-time counter view.
type MetricsSnapshot struct {
	RequestsCompleted  int64
	IncompleteFrames   int64
	ProtocolViolations int64
	IdleTimeouts       int64
	ActiveConnections  int64
	Connections        connmgr.Snapshot
}
