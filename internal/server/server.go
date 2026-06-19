// Package server is the RESP-facing front-door.
//
// One Server owns:
//   - a TCP listener
//   - a Dispatcher (router + handlers + WAL + backend)
//   - a sync.Server (inbound peer gRPC) and zero or more PeerLinks
package server

import (
	"context"
	"fmt"
	"net"
	"sync"

	"github.com/geoproxy/geoproxy/internal/proxy"
	"github.com/geoproxy/geoproxy/internal/resp"
	"go.uber.org/zap"
)

// Server is the RESP front-end.
type Server struct {
	Addr       string
	Dispatcher *proxy.Dispatcher
	Logger     *zap.Logger

	mu       sync.Mutex
	listener net.Listener
	closed   bool
	wg       sync.WaitGroup
}

// Listen begins serving. Returns immediately; goroutines fan out per
// connection.
func (s *Server) Listen() error {
	l, err := net.Listen("tcp", s.Addr)
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.listener = l
	s.mu.Unlock()
	s.wg.Add(1)
	go s.acceptLoop()
	return nil
}

// BoundAddr returns the actually-bound address (useful with port :0).
func (s *Server) BoundAddr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listener == nil {
		return ""
	}
	return s.listener.Addr().String()
}

// Shutdown closes the listener; existing connections complete naturally.
func (s *Server) Shutdown() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	l := s.listener
	s.mu.Unlock()
	if l != nil {
		_ = l.Close()
	}
	s.wg.Wait()
}

func (s *Server) acceptLoop() {
	defer s.wg.Done()
	for {
		c, err := s.listener.Accept()
		if err != nil {
			s.mu.Lock()
			closed := s.closed
			s.mu.Unlock()
			if closed {
				return
			}
			s.Logger.Warn("accept error", zap.Error(err))
			return
		}
		s.wg.Add(1)
		go s.serveConn(c)
	}
}

func (s *Server) serveConn(c net.Conn) {
	defer s.wg.Done()
	defer c.Close()
	r := resp.NewReader(c)
	w := resp.NewWriter(c)
	ctx := context.Background()
	for {
		cmd, err := r.ReadCommand()
		if err != nil {
			return
		}
		if err := s.Dispatcher.Dispatch(ctx, cmd, w); err != nil {
			_ = w.WriteError(fmt.Sprintf("ERR dispatch: %v", err))
			_ = w.Flush()
			return
		}
		if err := w.Flush(); err != nil {
			return
		}
	}
}
