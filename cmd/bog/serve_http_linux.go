//go:build linux

package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"
	"time"
)

func listenHTTP(addr string) (net.Listener, error) {
	if addr == "" {
		addr = ":http"
	}
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("listen on %q: %w", addr, err)
	}
	return listener, nil
}

type httpLifecycle struct {
	fatal, secondFatal <-chan error
	workerFailed       <-chan struct{}
	stop               func()
	wait               func(context.Context) error
	close              func(context.Context) error
	drainFailed        func() error
}

func newHTTPServer(handler http.Handler) *http.Server {
	return &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    1 << 20,
	}
}

func serveHTTP(process context.Context, listener net.Listener, server *http.Server, lifecycle httpLifecycle) error {
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	var serveErr, fatal error
	var serveReturned bool
	select {
	case <-process.Done():
	case serveErr = <-served:
		serveReturned = true
	case fatal = <-lifecycle.fatal:
	case fatal = <-lifecycle.secondFatal:
	case <-lifecycle.workerFailed:
	}
	drainErr := boundedShutdown(func(ctx context.Context) error {
		lifecycle.stop()
		if lifecycle.wait != nil {
			if err := lifecycle.wait(ctx); err != nil {
				return errors.Join(fmt.Errorf("join source followers (WAL remains open until exit): %w", err), lifecycle.drainFailed())
			}
		}
		if err := server.Shutdown(ctx); err != nil {
			if lifecycle.drainFailed != nil {
				err = errors.Join(err, lifecycle.drainFailed())
			}
			return fmt.Errorf("shutdown HTTP server (WAL remains open until exit): %w", err)
		}
		if !serveReturned {
			serveErr = <-served
		}
		if errors.Is(serveErr, http.ErrServerClosed) {
			serveErr = nil
		}
		if serveErr != nil {
			serveErr = fmt.Errorf("serve HTTP: %w", serveErr)
		}
		return errors.Join(serveErr, lifecycle.close(ctx))
	})
	// A worker can fail while the listener is draining an admitted request.
	for _, failures := range []<-chan error{lifecycle.fatal, lifecycle.secondFatal} {
	readFailures:
		for {
			select {
			case err, ok := <-failures:
				if !ok {
					break readFailures
				}
				fatal = errors.Join(fatal, err)
			default:
				break readFailures
			}
		}
	}
	return errors.Join(fatal, drainErr)
}

// Even filesystem close and sync calls can block beyond a context deadline.
func boundedShutdown(drain func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	finished := make(chan error, 1)
	go func() { finished <- drain(ctx) }()
	select {
	case err := <-finished:
		return err
	case <-ctx.Done():
		return fmt.Errorf("shutdown (WAL remains open until exit): %w", ctx.Err())
	}
}

// Limit accepted sockets across the entire server, including idle clients.
func limitHTTPConnections(listener net.Listener, limit int) net.Listener {
	return &connectionLimitedListener{
		Listener: listener, slots: make(chan struct{}, limit), closed: make(chan struct{}),
	}
}

type connectionLimitedListener struct {
	net.Listener
	slots  chan struct{}
	closed chan struct{}
	once   sync.Once
}

func (l *connectionLimitedListener) Accept() (net.Conn, error) {
	select {
	case l.slots <- struct{}{}:
	case <-l.closed:
		return nil, net.ErrClosed
	}
	conn, err := l.Listener.Accept()
	if err != nil {
		<-l.slots
		return nil, err
	}
	return &admittedConnection{Conn: conn, slots: l.slots}, nil
}

func (l *connectionLimitedListener) Close() error {
	l.once.Do(func() { close(l.closed) })
	return l.Listener.Close()
}

type admittedConnection struct {
	net.Conn
	slots chan struct{}
	once  sync.Once
	err   error
}

func (c *admittedConnection) Close() error {
	c.once.Do(func() {
		c.err = c.Conn.Close()
		<-c.slots
	})
	return c.err
}
