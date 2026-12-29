// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package fake

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"
)

func serveHealth(addr string, errCh chan<- error) (*http.Server, error) {
	if addr == "" {
		return nil, errors.New("fake driver health address is required")
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		if _, err := w.Write([]byte("ok\n")); err != nil {
			return
		}
	})
	// Bound a client that connects and never sends headers. This is the
	// HTTP server's read deadline, not a product setting.
	const readHeaderTimeout = 5 * time.Second
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: readHeaderTimeout}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("fake driver health listen %s: %w", addr, err)
	}
	go func() {
		err := srv.Serve(ln)
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("fake driver health: %w", err)
		}
	}()
	return srv, nil
}
func shutdownHealth(srv *http.Server) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = srv.Shutdown(ctx)
}
