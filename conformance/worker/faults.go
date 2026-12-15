package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// The values of CONFORMANCE_FAULT. Each breaks one rule of the worker contract.
const (
	faultRegisterNoRetry = "register-no-retry" // exits when the first registration fails
	faultSlowHeartbeat   = "slow-heartbeat"    // heartbeats once per 10 s
	faultPlainFail       = "plain-fail"        // reports every failure as retryable
	faultNoReregister    = "no-reregister"     // exits when the session is lost
	faultNoDrain         = "no-drain"          // exits at once on SIGTERM
	faultIgnoreStop      = "ignore-stop"       // never learns the stop list
)

const slowHeartbeatPeriod = 10 * time.Second

// installFault arms fault and returns the orchestrator URL the worker must use: upstream itself, or a
// reverse proxy on 127.0.0.1 in front of it that breaks the protocol exchange. An empty fault is a
// conformant worker; an unknown one is an error.
func installFault(fault, upstream string, log *slog.Logger) (string, error) {
	var tamper func(*http.Request, *http.Response) error
	var intercept func(http.ResponseWriter, *http.Request) bool
	switch fault {
	case "", faultPlainFail: // plain-fail is handled by the fatal handler
		return upstream, nil
	case faultNoDrain:
		exitOnSIGTERM()
		return upstream, nil
	case faultRegisterNoRetry:
		tamper = func(req *http.Request, resp *http.Response) error {
			if req.Method == http.MethodPost && req.URL.Path == "/v1/workers" && resp.StatusCode != http.StatusCreated {
				log.Error("registration failed; giving up", "status", resp.StatusCode)
				os.Exit(1)
			}
			return nil
		}
	case faultSlowHeartbeat:
		intercept = slowHeartbeat()
	case faultNoReregister:
		tamper = func(req *http.Request, resp *http.Response) error {
			if resp.StatusCode == http.StatusNotFound && (isPath(req, "/heartbeat") || isPath(req, "/poll")) {
				log.Error("session lost; giving up")
				os.Exit(1)
			}
			return nil
		}
	case faultIgnoreStop:
		tamper = func(req *http.Request, resp *http.Response) error {
			if resp.StatusCode == http.StatusOK && isPath(req, "/heartbeat") {
				return replaceBody(resp, `{"stopTaskIds":[]}`)
			}
			return nil
		}
	default:
		return "", fmt.Errorf("unknown CONFORMANCE_FAULT %q", fault)
	}
	return startProxy(upstream, tamper, intercept)
}

func isPath(r *http.Request, suffix string) bool {
	return strings.HasSuffix(r.URL.Path, suffix)
}

func exitOnSIGTERM() {
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, syscall.SIGTERM)
	go func() {
		<-ch
		os.Exit(0)
	}()
}

// slowHeartbeat forwards one heartbeat per slowHeartbeatPeriod and answers the others itself.
func slowHeartbeat() func(http.ResponseWriter, *http.Request) bool {
	var mu sync.Mutex
	var last time.Time
	return func(w http.ResponseWriter, r *http.Request) bool {
		if r.Method != http.MethodPost || !isPath(r, "/heartbeat") {
			return false
		}
		mu.Lock()
		forward := last.IsZero() || time.Since(last) >= slowHeartbeatPeriod
		if forward {
			last = time.Now()
		}
		mu.Unlock()
		if forward {
			return false
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"stopTaskIds":[]}`)
		return true
	}
}

func replaceBody(resp *http.Response, body string) error {
	if err := resp.Body.Close(); err != nil {
		return fmt.Errorf("close upstream body: %w", err)
	}
	resp.Body = io.NopCloser(bytes.NewReader([]byte(body)))
	resp.ContentLength = int64(len(body))
	resp.Header.Set("Content-Length", strconv.Itoa(len(body)))
	return nil
}

// startProxy serves a reverse proxy to upstream on a free loopback port and returns its URL. intercept may
// answer a request itself (it returns true); tamper may rewrite an upstream answer.
func startProxy(upstream string, tamper func(*http.Request, *http.Response) error, intercept func(http.ResponseWriter, *http.Request) bool) (string, error) {
	target, err := url.Parse(upstream)
	if err != nil || target.Host == "" {
		return "", fmt.Errorf("CELLO_ORCHESTRATOR_URL %q is not a URL", upstream)
	}
	rp := httputil.NewSingleHostReverseProxy(target) //nolint:gosec // the target is the worker's own CELLO_ORCHESTRATOR_URL
	if tamper != nil {
		rp.ModifyResponse = func(resp *http.Response) error { return tamper(resp.Request, resp) }
	}
	ln, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		return "", fmt.Errorf("listen: %w", err)
	}
	handler := http.Handler(rp)
	if intercept != nil {
		handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !intercept(w, r) {
				rp.ServeHTTP(w, r)
			}
		})
	}
	srv := &http.Server{Handler: handler, ReadHeaderTimeout: 10 * time.Second}
	go func() { _ = srv.Serve(ln) }()
	return "http://" + ln.Addr().String(), nil
}
