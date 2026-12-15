package audit

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cellodotdev/cello/internal/platform/auditx"
	"github.com/cellodotdev/cello/internal/platform/authn"
)

var (
	teamA = authn.Principal{Username: "system:serviceaccount:team-a:api", Namespace: "team-a", ServiceAccount: "api"}
	admin = authn.Principal{Username: "system:serviceaccount:ops:admin", Namespace: "ops", ServiceAccount: "admin", ClusterWide: true}
)

// fakeLister holds records newest first and filters like the store does.
type fakeLister struct {
	records []auditx.Record
	err     error

	calls  int
	filter Filter // what List received last
}

func (f *fakeLister) List(_ context.Context, filter Filter) ([]auditx.Record, bool, error) {
	f.calls++
	f.filter = filter
	if f.err != nil {
		return nil, false, f.err
	}
	var out []auditx.Record
	for _, r := range f.records {
		if (filter.AllNamespaces || r.Namespace == filter.Namespace) && (filter.Before == 0 || r.ID < filter.Before) {
			out = append(out, r)
		}
	}
	more := len(out) > filter.Limit
	if more {
		out = out[:filter.Limit]
	}
	return out, more, nil
}

func records() []auditx.Record {
	at := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	return []auditx.Record{
		{ID: 5, At: at, Principal: "p", Method: "POST", Route: "/v1/workers", Status: 201, SourceAddress: "10.0.0.1"}, // no namespace
		{ID: 4, At: at, Principal: "p", Method: "POST", Route: "/v1/runs/{runId}/cancel", Status: 200, Namespace: "team-b", Pipeline: "x", RunID: "11111111-1111-1111-1111-111111111111", SourceAddress: "10.0.0.2"},
		{ID: 3, At: at, Principal: "p", Method: "POST", Route: "/v1/pipelines/{namespace}/{name}/runs", Status: 201, Namespace: "team-a", Pipeline: "x", SourceAddress: "10.0.0.3"},
		{ID: 2, At: at, Principal: "p", Method: "POST", Route: "/v1/pipelines/{namespace}/{name}/runs", Status: 403, Namespace: "team-b", Pipeline: "y", SourceAddress: "10.0.0.4"},
		{ID: 1, At: at, Principal: "p", Method: "POST", Route: "/v1/runs/{runId}/retry", Status: 404, Namespace: "team-a", Pipeline: "x", SourceAddress: "10.0.0.5"},
	}
}

func list(t *testing.T, f *fakeLister, p authn.Principal, query string) (*httptest.ResponseRecorder, listResponse) {
	t.Helper()
	mux := http.NewServeMux()
	Routes(mux, Deps{Records: f, Log: slog.New(slog.DiscardHandler)})
	req := httptest.NewRequestWithContext(authn.WithPrincipal(t.Context(), p), http.MethodGet, "/v1/audit"+query, nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	var out listResponse
	if rec.Code == http.StatusOK {
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("body %s: %v", rec.Body, err)
		}
	}
	return rec, out
}

func idsOf(out listResponse) []int64 {
	ids := []int64{}
	for _, r := range out.Records {
		ids = append(ids, r.ID)
	}
	return ids
}

func TestVisibility(t *testing.T) {
	tests := []struct {
		name      string
		principal authn.Principal
		query     string
		want      []int64
		listed    bool // whether the store was asked
	}{
		{name: "a namespace sees its own records only", principal: teamA, want: []int64{3, 1}, listed: true},
		{name: "a namespace never sees the records without a namespace", principal: teamA, query: "?namespace=team-a", want: []int64{3, 1}, listed: true},
		{name: "another namespace gives an empty list", principal: teamA, query: "?namespace=team-b", want: []int64{}},
		{name: "cluster-wide sees everything, records without a namespace included", principal: admin, want: []int64{5, 4, 3, 2, 1}, listed: true},
		{name: "cluster-wide can narrow", principal: admin, query: "?namespace=team-b", want: []int64{4, 2}, listed: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := &fakeLister{records: records()}
			rec, out := list(t, f, tt.principal, tt.query)
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d; body %s", rec.Code, rec.Body)
			}
			if got := idsOf(out); !slices.Equal(got, tt.want) {
				t.Errorf("record ids = %v, want %v", got, tt.want)
			}
			if (f.calls > 0) != tt.listed {
				t.Errorf("store calls = %d, want a call: %v", f.calls, tt.listed)
			}
			if tt.principal.ClusterWide && tt.query == "" && !f.filter.AllNamespaces {
				t.Errorf("filter = %+v, want AllNamespaces for a cluster-wide caller without a namespace", f.filter)
			}
			if !tt.principal.ClusterWide && strings.Contains(rec.Body.String(), "team-b") {
				t.Errorf("the response names team-b: %s", rec.Body)
			}
		})
	}
}

func TestLimitAndCursor(t *testing.T) {
	t.Run("pages follow the cursor and end without one", func(t *testing.T) {
		f := &fakeLister{records: records()}
		_, first := list(t, f, admin, "?limit=2")
		if got := idsOf(first); !slices.Equal(got, []int64{5, 4}) || first.NextCursor == "" {
			t.Fatalf("first page = %v cursor %q, want ids 5,4 and a cursor", got, first.NextCursor)
		}
		_, second := list(t, f, admin, "?limit=2&cursor="+first.NextCursor)
		if got := idsOf(second); !slices.Equal(got, []int64{3, 2}) || second.NextCursor == "" {
			t.Fatalf("second page = %v, want ids 3,2 and a cursor", got)
		}
		_, last := list(t, f, admin, "?limit=2&cursor="+second.NextCursor)
		if got := idsOf(last); !slices.Equal(got, []int64{1}) || last.NextCursor != "" {
			t.Fatalf("last page = %v cursor %q, want id 1 and no cursor", got, last.NextCursor)
		}
	})

	tests := []struct {
		name  string
		query string
		want  string
	}{
		{name: "limit zero", query: "?limit=0", want: "limit must be an integer between 1 and 200"},
		{name: "limit too large", query: "?limit=201", want: "limit must be an integer between 1 and 200"},
		{name: "limit not a number", query: "?limit=many", want: "limit must be an integer between 1 and 200"},
		{name: "cursor not base64", query: "?cursor=***", want: "cursor is not valid"},
		{name: "cursor not JSON", query: "?cursor=" + base64.RawURLEncoding.EncodeToString([]byte("nope")), want: "cursor is not valid"},
		{name: "cursor without an id", query: "?cursor=" + base64.RawURLEncoding.EncodeToString([]byte(`{"id":0}`)), want: "cursor is not valid"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := &fakeLister{records: records()}
			rec, _ := list(t, f, admin, tt.query)
			var body struct{ Code, Error string }
			if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || rec.Code != http.StatusBadRequest || body.Code != "invalid_request" || body.Error != tt.want {
				t.Fatalf("response = %d %s, want 400 invalid_request %q", rec.Code, rec.Body, tt.want)
			}
			if f.calls != 0 {
				t.Error("the store was asked for an invalid request")
			}
		})
	}
}

func TestListFailure(t *testing.T) {
	rec, _ := list(t, &fakeLister{err: errors.New("db down")}, admin, "")
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", rec.Code)
	}
}
