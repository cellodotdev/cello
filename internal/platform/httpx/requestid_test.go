package httpx

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/cellodotdev/cello/internal/platform/logx"
)

func serveWithRequestID(t *testing.T, header string) (responseID string, line map[string]any) {
	t.Helper()
	var buf bytes.Buffer
	log := slog.New(logx.NewHandler(slog.NewJSONHandler(&buf, nil)))
	handler := RequestID(RequestLogger(log, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})))

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/x", nil)
	if header != "" {
		req.Header.Set("X-Request-Id", header)
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if err := json.Unmarshal(bytes.TrimSpace(buf.Bytes()), &line); err != nil {
		t.Fatalf("log output %q: %v", buf.String(), err)
	}
	return rec.Header().Get("X-Request-Id"), line
}

func TestRequestIDKeepsAValidHeader(t *testing.T) {
	id, line := serveWithRequestID(t, "abc")
	if id != "abc" || line["request_id"] != "abc" || line["msg"] != "http request" {
		t.Errorf("response id = %q, log line = %v; want abc in both", id, line)
	}
}

func TestRequestIDGeneratesOneWhenMissingOrInvalid(t *testing.T) {
	for name, header := range map[string]string{
		"missing":  "",
		"too long": strings.Repeat("a", 200),
		"space":    "has space",
	} {
		t.Run(name, func(t *testing.T) {
			id, line := serveWithRequestID(t, header)
			if len(id) != 32 || id == header || line["request_id"] != id {
				t.Errorf("response id = %q, log request_id = %v; want a generated 32-character id in both", id, line["request_id"])
			}
		})
	}
}
