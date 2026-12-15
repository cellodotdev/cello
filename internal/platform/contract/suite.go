package contract

import (
	"errors"
	"fmt"
	"mime"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// ValidateResponse checks a response of the operation with the given ServeMux pattern against the spec:
// the status must be documented, a response without content must have an empty body, and one with content
// must be JSON that validates against the media type's schema.
func (s *Spec) ValidateResponse(pattern string, status int, header http.Header, body []byte) error {
	op, ok := s.ops[pattern]
	if !ok {
		return fmt.Errorf("contract: %s is not in the spec", pattern)
	}
	raw, ok := op.responses[strconv.Itoa(status)]
	if !ok {
		return fmt.Errorf("contract: %s: status %d is not documented", pattern, status)
	}
	resp, err := s.deref(raw)
	if err != nil {
		return fmt.Errorf("contract: %s %d: %w", pattern, status, err)
	}
	content, hasContent := resp["content"].(map[string]any)
	if !hasContent {
		if len(body) != 0 {
			return fmt.Errorf("contract: %s %d: documented without content but has a body: %s", pattern, status, body)
		}
		return nil
	}
	if typ, _, _ := mime.ParseMediaType(header.Get("Content-Type")); typ != jsonMedia {
		return fmt.Errorf("contract: %s %d: Content-Type is %q, want %s", pattern, status, header.Get("Content-Type"), jsonMedia)
	}
	instance, err := decodeJSON(body)
	if err != nil {
		return fmt.Errorf("contract: %s %d: %w: %s", pattern, status, err, body)
	}
	media, _ := content[jsonMedia].(map[string]any)
	schema, ok := media["schema"]
	if !ok {
		return nil
	}
	m, err := s.deref(schema)
	if err != nil {
		return fmt.Errorf("contract: %s %d: %w", pattern, status, err)
	}
	err = errors.Join(s.validate(m, "", instance, ""), errors.Join(s.undeclared(m, instance, "")...))
	if err != nil {
		return fmt.Errorf("contract: %s %d: response does not match the spec: %w\nbody: %s", pattern, status, err, body)
	}
	return nil
}

// sampleID fills every path placeholder of SamplePath: a well-formed UUID no handler has a record for.
const sampleID = "11111111-1111-1111-1111-111111111111"

// SamplePath returns the method and a concrete path for a ServeMux pattern such as "GET /v1/runs/{runId}",
// with every placeholder replaced by a UUID, for requests that must be rejected before any handler runs.
func SamplePath(pattern string) (method, path string) {
	method, path, _ = strings.Cut(pattern, " ")
	return method, placeholder.ReplaceAllString(path, sampleID)
}

// diffRoutes lists the routes without an operation and the operations without a route.
func diffRoutes(spec *Spec, patterns []string) []string {
	var out []string
	for _, p := range patterns {
		if _, ok := spec.ops[p]; !ok {
			out = append(out, "route "+p+" has no operation in the spec")
		}
	}
	for _, op := range spec.Operations() {
		if !slices.Contains(patterns, op.Pattern()) {
			out = append(out, "operation "+op.Pattern()+" has no route")
		}
	}
	slices.Sort(out)
	return out
}

// Suite serves requests and checks every response against a spec, then reports the documented
// (operation, status) pairs that no request produced.
type Suite struct {
	spec *Spec
	mu   sync.Mutex
	seen map[string]bool // "<pattern> <status>"
}

// NewSuite fails t for every route without an operation and every operation without a route.
func NewSuite(t *testing.T, spec *Spec, patterns []string) *Suite {
	t.Helper()
	for _, problem := range diffRoutes(spec, patterns) {
		t.Errorf("contract: %s", problem)
	}
	return &Suite{spec: spec, seen: map[string]bool{}}
}

// Serve runs req through h and fails t when the response does not match the operation ServeMux chose.
func (s *Suite) Serve(t *testing.T, h http.Handler, req *http.Request) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if req.Pattern == "" {
		t.Errorf("contract: no route matched %s %s", req.Method, req.URL.Path)
		return rec
	}
	if err := s.spec.ValidateResponse(req.Pattern, rec.Code, rec.Header(), rec.Body.Bytes()); err != nil {
		t.Error(err)
	}
	s.mu.Lock()
	s.seen[req.Pattern+" "+strconv.Itoa(rec.Code)] = true
	s.mu.Unlock()
	return rec
}

// Finish fails t for every documented status that no Serve call produced.
func (s *Suite) Finish(t *testing.T) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	var missing []string
	for _, op := range s.spec.Operations() {
		for _, status := range op.Statuses {
			if !s.seen[op.Pattern()+" "+strconv.Itoa(status)] {
				missing = append(missing, op.Pattern()+" "+strconv.Itoa(status))
			}
		}
	}
	if len(missing) > 0 {
		t.Errorf("contract: documented responses no case produced:\n  %s", strings.Join(missing, "\n  "))
	}
}
