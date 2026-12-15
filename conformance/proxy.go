package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync"
)

const internalErrorBody = `{"code":"internal","error":"internal error"}`

// proxy is the orchestrator address the worker under test sees. It forwards everything unchanged until a
// scenario arms a fault.
type proxy struct {
	rp *httputil.ReverseProxy

	mu           sync.Mutex
	failures     []*failure
	dropDelivery bool
}

type failure struct {
	method, pathSuffix string
	remaining, status  int
}

func newProxy(upstream *url.URL) *proxy {
	// A worker that is killed mid-request makes the reverse proxy log a canceled context; that is expected.
	p := &proxy{rp: httputil.NewSingleHostReverseProxy(upstream)}
	p.rp.ErrorLog = log.New(io.Discard, "", 0)
	p.rp.ModifyResponse = p.modifyResponse
	return p
}

// FailNext answers the next n requests whose method is method and whose path ends in pathSuffix with
// status and an internal error body, without forwarding them.
func (p *proxy) FailNext(method, pathSuffix string, n, status int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.failures = append(p.failures, &failure{method: method, pathSuffix: pathSuffix, remaining: n, status: status})
}

// DropNextDelivery makes the orchestrator assign a task that its worker never learns about: the first poll
// whose answer carries tasks is answered 502 instead.
func (p *proxy) DropNextDelivery() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.dropDelivery = true
}

// Reset clears every armed fault.
func (p *proxy) Reset() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.failures = nil
	p.dropDelivery = false
}

func (p *proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if status := p.nextFailure(r); status != 0 {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = io.WriteString(w, internalErrorBody)
		return
	}
	p.rp.ServeHTTP(w, r)
}

// nextFailure consumes one armed failure that matches r and returns its status, or 0.
func (p *proxy) nextFailure(r *http.Request) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, f := range p.failures {
		if f.remaining > 0 && f.method == r.Method && strings.HasSuffix(r.URL.Path, f.pathSuffix) {
			f.remaining--
			return f.status
		}
	}
	return 0
}

func (p *proxy) takeDrop() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	dropped := p.dropDelivery
	p.dropDelivery = false
	return dropped
}

func (p *proxy) armedDrop() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.dropDelivery
}

func (p *proxy) modifyResponse(resp *http.Response) error {
	req := resp.Request
	if req.Method != http.MethodPost || !strings.HasSuffix(req.URL.Path, "/poll") || resp.StatusCode != http.StatusOK || !p.armedDrop() {
		return nil
	}
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("proxy: read poll answer: %w", err)
	}
	if err := resp.Body.Close(); err != nil {
		return fmt.Errorf("proxy: close poll answer: %w", err)
	}
	var answer struct {
		Tasks []json.RawMessage `json:"tasks"`
	}
	if json.Unmarshal(raw, &answer) == nil && len(answer.Tasks) > 0 && p.takeDrop() {
		resp.StatusCode = http.StatusBadGateway
		resp.Status = fmt.Sprintf("%d %s", resp.StatusCode, http.StatusText(resp.StatusCode))
		raw = []byte(`{"code":"internal","error":"bad gateway"}`)
	}
	resp.Body = io.NopCloser(bytes.NewReader(raw))
	resp.ContentLength = int64(len(raw))
	resp.Header.Set("Content-Length", fmt.Sprint(len(raw)))
	return nil
}
