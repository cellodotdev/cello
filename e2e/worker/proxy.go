package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"
)

// proxy forwards TCP connections to the orchestrator and can be cut: for a while every open connection is closed and new
// ones are refused, as a network partition between a worker and the orchestrator would.
type proxy struct {
	upstream string
	log      *slog.Logger

	mu       sync.Mutex
	conns    map[net.Conn]struct{}
	cutUntil time.Time
}

// runProxy serves the proxy on :8080 and its control endpoint on :9090 until the process is killed.
//
//	GET /healthz            200
//	GET /cut?seconds=N      closes every connection, refuses new ones for N seconds, answers 204
func runProxy(log *slog.Logger) int {
	p := &proxy{upstream: os.Getenv("E2E_PROXY_UPSTREAM"), log: log, conns: map[net.Conn]struct{}{}}
	if p.upstream == "" {
		log.Error("E2E_PROXY_UPSTREAM is required")
		return 2
	}
	lis, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", ":8080")
	if err != nil {
		log.Error("listen", "error", err)
		return 1
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /cut", func(w http.ResponseWriter, r *http.Request) {
		seconds, err := strconv.Atoi(r.URL.Query().Get("seconds"))
		if err != nil || seconds < 0 {
			http.Error(w, "seconds must be a non-negative integer", http.StatusBadRequest)
			return
		}
		p.cut(time.Duration(seconds) * time.Second)
		w.WriteHeader(http.StatusNoContent)
	})
	go func() {
		if err := (&http.Server{Addr: ":9090", Handler: mux, ReadHeaderTimeout: 5 * time.Second}).ListenAndServe(); err != nil {
			log.Error("control server", "error", err)
			os.Exit(1)
		}
	}()
	for {
		client, err := lis.Accept()
		if err != nil {
			log.Error("accept", "error", err)
			return 1
		}
		go p.serve(client)
	}
}

func (p *proxy) cut(d time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.cutUntil = time.Now().Add(d)
	for c := range p.conns {
		_ = c.Close()
	}
	p.log.Info("cut", "seconds", d.Seconds())
}

func (p *proxy) serve(client net.Conn) {
	p.mu.Lock()
	cut := time.Now().Before(p.cutUntil)
	p.mu.Unlock()
	if cut {
		_ = client.Close()
		return
	}
	server, err := (&net.Dialer{Timeout: 5 * time.Second}).DialContext(context.Background(), "tcp", p.upstream)
	if err != nil {
		p.log.Warn("dial upstream", "error", err)
		_ = client.Close()
		return
	}
	p.mu.Lock()
	// A cut that arrived while dialling must not leave this connection open.
	if time.Now().Before(p.cutUntil) {
		p.mu.Unlock()
		_ = client.Close()
		_ = server.Close()
		return
	}
	p.conns[client], p.conns[server] = struct{}{}, struct{}{}
	p.mu.Unlock()

	var wg sync.WaitGroup
	pipe := func(dst, src net.Conn) {
		defer wg.Done()
		if _, err := io.Copy(dst, src); err != nil && !errors.Is(err, net.ErrClosed) {
			p.log.Debug("copy", "error", fmt.Sprint(err))
		}
		_ = dst.Close()
		_ = src.Close()
	}
	wg.Add(2)
	go pipe(server, client)
	go pipe(client, server)
	wg.Wait()
	p.mu.Lock()
	delete(p.conns, client)
	delete(p.conns, server)
	p.mu.Unlock()
}
