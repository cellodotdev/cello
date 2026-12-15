package httpx

import (
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestServerRefusesOversizedHeadersBeforeTheHandler(t *testing.T) {
	var called atomic.Bool
	srv := NewServer("", http.HandlerFunc(func(http.ResponseWriter, *http.Request) { called.Store(true) }),
		ServerLimits{ReadTimeout: time.Minute, WriteTimeout: time.Minute, IdleTimeout: time.Minute})
	lis, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(func() { _ = srv.Close() })

	url := "http://" + lis.Addr().String() + "/"
	tests := []struct {
		name       string
		header     string
		wantStatus int
		wantCalled bool
	}{
		{name: "headers within the limit", header: strings.Repeat("a", 32<<10), wantStatus: http.StatusOK, wantCalled: true},
		{name: "headers past the limit", header: strings.Repeat("a", 128<<10), wantStatus: http.StatusRequestHeaderFieldsTooLarge},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			called.Store(false)
			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("X-Big", tt.header)
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode != tt.wantStatus || called.Load() != tt.wantCalled {
				t.Fatalf("status = %d (handler called: %v), want %d (called: %v)", resp.StatusCode, called.Load(), tt.wantStatus, tt.wantCalled)
			}
		})
	}
}
