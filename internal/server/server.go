package server

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"binsafe/internal/proto"
)

// Flags on response frames.
const (
	FlagOK    uint8 = 0
	FlagError uint8 = 1
)

// maxErrorDetail bounds the human-readable text in an error frame so a
// response can never exceed the frame size cap.
const maxErrorDetail = 256

// Stable error codes returned inside error frames.
const (
	codeTruncated   uint16 = 1
	codeTooLarge    uint16 = 2
	codeDepth       uint16 = 3
	codeMalformed   uint16 = 4
	codeRateLimited uint16 = 5
	codeFrameLimit  uint16 = 6
	codeInternal    uint16 = 7
)

// Stats is a point-in-time snapshot of server health. Zero crashes/hangs is
// asserted externally; these counters make bad-input behaviour observable.
type Stats struct {
	ActiveConnections int64
	TotalConnections  int64
	RejectedAdmission int64
	FramesOK          int64
	FramesBad         int64
	PanicsRecovered   int64
	FrameBytesInUse   int
}

// Server is the hardened binary service.
type Server struct {
	limits Limits
	ln     net.Listener

	connSlots chan struct{}
	ips       *ipCounter
	budget    *frameBudget

	active   atomic.Int64
	total    atomic.Int64
	rejected atomic.Int64
	ok       atomic.Int64
	bad      atomic.Int64
	panics   atomic.Int64

	closeOnce sync.Once
	closed    chan struct{}
	wg        sync.WaitGroup
}

// New creates a server with the given limits.
func New(limits Limits) *Server {
	return &Server{
		limits:    limits,
		connSlots: make(chan struct{}, limits.MaxConnections),
		ips:       newIPCounter(),
		budget:    newFrameBudget(limits.FrameBudgetBytes),
		closed:    make(chan struct{}),
	}
}

// Bind creates a listener and attaches it synchronously, so Addr is safe to
// call before Serve runs.
func (s *Server) Bind(network, addr string) (net.Listener, error) {
	ln, err := net.Listen(network, addr)
	if err != nil {
		return nil, err
	}
	s.ln = ln
	return ln, nil
}

// Serve accepts on ln until it is closed by Shutdown or fails fatally.
func (s *Server) Serve(ln net.Listener) error {
	for {
		conn, err := ln.Accept()
		if err != nil {
			select {
			case <-s.closed:
				return nil
			default:
			}
			var nerr net.Error
			if errors.As(err, &nerr) && nerr.Timeout() {
				continue
			}
			return fmt.Errorf("accept: %w", err)
		}
		select {
		case s.connSlots <- struct{}{}:
		default:
			s.rejected.Add(1)
			s.refuse(conn, codeRateLimited)
			continue
		}
		ip := remoteIP(conn)
		if !s.ips.admit(ip, s.limits.MaxConnectionsPerIP) {
			s.rejected.Add(1)
			<-s.connSlots
			s.refuse(conn, codeRateLimited)
			continue
		}
		s.total.Add(1)
		s.active.Add(1)
		s.wg.Add(1)
		go s.handle(conn)
	}
}

// Addr returns the bound address once Serve has started.
func (s *Server) Addr() net.Addr {
	if s.ln == nil {
		return nil
	}
	return s.ln.Addr()
}

// Shutdown stops accepting and waits for in-flight handlers up to the limit.
func (s *Server) Shutdown() error {
	var err error
	s.closeOnce.Do(func() {
		close(s.closed)
		if s.ln != nil {
			err = s.ln.Close()
		}
		done := make(chan struct{})
		go func() {
			s.wg.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(s.limits.ShutdownTimeout):
		}
	})
	return err
}

// Snapshot returns current counters and memory-budget usage.
func (s *Server) Snapshot() Stats {
	return Stats{
		ActiveConnections: s.active.Load(),
		TotalConnections:  s.total.Load(),
		RejectedAdmission: s.rejected.Load(),
		FramesOK:          s.ok.Load(),
		FramesBad:         s.bad.Load(),
		PanicsRecovered:   s.panics.Load(),
		FrameBytesInUse:   s.budget.inUse(),
	}
}

func (s *Server) handle(conn net.Conn) {
	defer func() {
		if r := recover(); r != nil {
			// Last-resort guard: a parser bug must kill one connection,
			// never the process.
			s.panics.Add(1)
			_ = conn.Close()
		}
		conn.Close()
		<-s.connSlots
		s.ips.release(remoteIP(conn))
		s.active.Add(-1)
		s.wg.Done()
	}()

	if tcp, ok := conn.(*net.TCPConn); ok {
		_ = tcp.SetKeepAlive(true)
		_ = tcp.SetNoDelay(true)
	}

	alloc := &proto.Allocator{
		Alloc: func(size int) ([]byte, error) {
			if !s.budget.tryAcquire(size) {
				return nil, ErrBudgetExhausted
			}
			return make([]byte, size), nil
		},
		Free: func(buf []byte) {
			s.budget.release(cap(buf))
		},
	}

	frames := 0
	for {
		if frames >= s.limits.MaxFramesPerConn {
			s.sendError(conn, codeFrameLimit, "frame limit per connection reached")
			return
		}
		// Three deadlines cooperate: the first byte must arrive within
		// HeaderTimeout (slowloris cap), consecutive reads stay within
		// IdleReadTimeout, and the whole frame completes within FrameTimeout
		// regardless of body size.
		headerDeadline := time.Now().Add(s.limits.HeaderTimeout)
		frameDeadline := time.Now().Add(s.limits.FrameTimeout)
		_ = conn.SetReadDeadline(headerDeadline)
		bounded := &deadlineReader{
			conn:         conn,
			total:        frameDeadline,
			idleInterval: s.limits.IdleReadTimeout,
		}
		body, _, err := proto.ReadFrame(bounded, alloc)
		if err != nil {
			if errors.Is(err, io.EOF) {
				return
			}
			s.bad.Add(1)
			code := classify(err)
			if code == codeInternal {
				// Budget exhaustion or I/O failure: close without further
				// allocation so the client can retry on a fresh connection.
				return
			}
			if !s.sendError(conn, code, err.Error()) {
				return
			}
			// A framing error desynchronises the stream; nothing after it is
			// parseable, so drop the connection.
			return
		}
		frames++
		msg, perr := proto.DecodeMessage(body)
		alloc.Free(body)
		if perr != nil {
			s.bad.Add(1)
			if !s.sendError(conn, classify(perr), perr.Error()) {
				return
			}
			return
		}
		if msg.Type == proto.MsgShutdown && isLoopback(conn) {
			s.ok.Add(1)
			if s.sendOK(conn, encodePong()) {
				go func() { _ = s.Shutdown() }()
			}
			return
		}
		resp := handleMessage(msg)
		payload, encErr := proto.EncodeMessage(resp)
		if encErr != nil {
			s.bad.Add(1)
			if !s.sendError(conn, codeMalformed, encErr.Error()) {
				return
			}
			return
		}
		_ = conn.SetWriteDeadline(time.Now().Add(s.limits.WriteTimeout))
		if err := proto.WriteFrame(conn, FlagOK, payload); err != nil {
			return
		}
		s.ok.Add(1)
	}
}

func (s *Server) sendOK(conn net.Conn, payload []byte) bool {
	_ = conn.SetWriteDeadline(time.Now().Add(s.limits.WriteTimeout))
	return proto.WriteFrame(conn, FlagOK, payload) == nil
}

func (s *Server) sendError(conn net.Conn, code uint16, detail string) bool {
	_ = conn.SetWriteDeadline(time.Now().Add(s.limits.WriteTimeout))
	if len(detail) > maxErrorDetail {
		detail = detail[:maxErrorDetail]
	}
	payload := make([]byte, 2+len(detail))
	binary.BigEndian.PutUint16(payload, code)
	copy(payload[2:], detail)
	return proto.WriteFrame(conn, FlagError, payload) == nil
}

func (s *Server) refuse(conn net.Conn, code uint16) {
	_ = conn.SetWriteDeadline(time.Now().Add(s.limits.WriteTimeout))
	_ = proto.WriteFrame(conn, FlagError, errorPayload(code, "connection limit"))
	_ = conn.Close()
}

func errorPayload(code uint16, detail string) []byte {
	if len(detail) > maxErrorDetail {
		detail = detail[:maxErrorDetail]
	}
	payload := make([]byte, 2+len(detail))
	binary.BigEndian.PutUint16(payload, code)
	copy(payload[2:], detail)
	return payload
}

func classify(err error) uint16 {
	switch {
	case errors.Is(err, proto.ErrTruncated):
		return codeTruncated
	case errors.Is(err, proto.ErrFrameTooLarge):
		return codeTooLarge
	case errors.Is(err, proto.ErrDepth):
		return codeDepth
	case errors.Is(err, proto.ErrMalformed):
		return codeMalformed
	case errors.Is(err, ErrBudgetExhausted):
		return codeRateLimited
	default:
		return codeInternal
	}
}

func remoteIP(conn net.Conn) string {
	host, _, err := net.SplitHostPort(conn.RemoteAddr().String())
	if err != nil {
		return conn.RemoteAddr().String()
	}
	return host
}

func isLoopback(conn net.Conn) bool {
	ip := net.ParseIP(remoteIP(conn))
	return ip != nil && ip.IsLoopback()
}

// ListenAndServe is a convenience wrapper used by the binary.
func ListenAndServe(addr string, limits Limits) (*Server, error) {
	srv := New(limits)
	ln, err := srv.Bind("tcp", addr)
	if err != nil {
		return nil, err
	}
	go func() { _ = srv.Serve(ln) }()
	return srv, nil
}
