package contract

import (
	"net/http"
	"strings"
	"testing"
)

func mustParse(t *testing.T, doc string) *Spec {
	t.Helper()
	s, err := Parse([]byte(doc))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	return s
}

// schemaSpec wraps one schema as the 200 response of GET /x.
func schemaSpec(schema string) string {
	return `{"openapi":"3.1.0","info":{"title":"t","version":"1"},"paths":{"/x":{"get":{"operationId":"x","responses":{"200":{"description":"ok","content":{"application/json":{"schema":` + schema + `}}}}}}},
	"components":{"schemas":{"Num":{"type":"integer"}}}}`
}

func TestValidatorKeywords(t *testing.T) {
	tests := []struct {
		name, schema, ok, bad string
	}{
		{"type string", `{"type":"string"}`, `"a"`, `1`},
		{"type array of types", `{"type":["string","null"]}`, `null`, `1`},
		{"integer accepts whole numbers", `{"type":"integer"}`, `3`, `3.5`},
		{"number", `{"type":"number"}`, `3.5`, `"3"`},
		{"boolean", `{"type":"boolean"}`, `true`, `"true"`},
		{"required", `{"type":"object","required":["a"]}`, `{"a":1}`, `{}`},
		{"properties", `{"properties":{"a":{"type":"string"}}}`, `{"a":"x"}`, `{"a":1}`},
		{"additionalProperties false", `{"properties":{"a":{}},"additionalProperties":false}`, `{"a":1}`, `{"b":1}`},
		{"additionalProperties schema", `{"additionalProperties":{"type":"integer"}}`, `{"a":1}`, `{"a":"x"}`},
		{"items", `{"items":{"type":"integer"}}`, `[1,2]`, `[1,"2"]`},
		{"enum", `{"enum":["a","b"]}`, `"a"`, `"c"`},
		{"const", `{"const":"a"}`, `"a"`, `"b"`},
		{"allOf", `{"allOf":[{"type":"object"},{"required":["a"]}]}`, `{"a":1}`, `{}`},
		{"oneOf", `{"oneOf":[{"type":"string"},{"type":"integer"}]}`, `1`, `true`},
		{"oneOf rejects two matches", `{"oneOf":[{"type":"integer"},{"type":"number"}]}`, `1.5`, `1`},
		{"anyOf", `{"anyOf":[{"type":"string"},{"type":"integer"}]}`, `1`, `true`},
		{"pattern", `{"pattern":"^a+$"}`, `"aa"`, `"ab"`},
		{"minLength", `{"minLength":2}`, `"ab"`, `"a"`},
		{"maxLength", `{"maxLength":2}`, `"ab"`, `"abc"`},
		{"minimum", `{"minimum":1}`, `1`, `0`},
		{"maximum", `{"maximum":1}`, `1`, `2`},
		{"minItems", `{"minItems":1}`, `[1]`, `[]`},
		{"maxItems", `{"maxItems":1}`, `[1]`, `[1,2]`},
		{"uniqueItems", `{"uniqueItems":true}`, `[1,2]`, `[1,1]`},
		{"format date-time", `{"type":"string","format":"date-time"}`, `"2026-12-05T12:00:00Z"`, `"yesterday"`},
		{"$ref", `{"$ref":"#/components/schemas/Num"}`, `1`, `"x"`},
		{"annotations are ignored", `{"description":"d","title":"t","default":1,"example":2,"readOnly":true,"type":"integer"}`, `1`, `"x"`},
		{"empty schema accepts anything", `{}`, `{"a":[1]}`, ``},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := mustParse(t, schemaSpec(tt.schema))
			hdr := http.Header{"Content-Type": {"application/json"}}
			if err := s.ValidateResponse("GET /x", 200, hdr, []byte(tt.ok)); err != nil {
				t.Fatalf("valid instance rejected: %v", err)
			}
			if tt.bad == "" {
				return
			}
			if err := s.ValidateResponse("GET /x", 200, hdr, []byte(tt.bad)); err == nil {
				t.Fatalf("invalid instance %s accepted", tt.bad)
			}
		})
	}
}

func TestResponsesMayNotCarryUndeclaredProperties(t *testing.T) {
	const withRef = `{"openapi":"3.1.0","info":{"title":"t","version":"1"},"paths":{"/x":{"get":{"operationId":"x","responses":{"200":{"description":"ok","content":{"application/json":{"schema":{"$ref":"#/components/schemas/Outer"}}}}}}}},
	"components":{"schemas":{
		"Base":{"type":"object","properties":{"id":{"type":"string"}}},
		"Outer":{"allOf":[{"$ref":"#/components/schemas/Base"}],"type":"object","properties":{
			"items":{"type":"array","items":{"$ref":"#/components/schemas/Base"}},
			"free":{"type":"object"},
			"open":{"type":"object","properties":{"a":{}},"additionalProperties":true}}}}}}`
	s := mustParse(t, withRef)
	hdr := http.Header{"Content-Type": {"application/json"}}
	tests := []struct {
		name, body string
		ok         bool
	}{
		{"declared in the schema and in an allOf member", `{"id":"1","items":[{"id":"2"}]}`, true},
		{"free-form objects take any property", `{"free":{"anything":[1]}}`, true},
		{"additionalProperties opens an object", `{"open":{"a":1,"b":2}}`, true},
		{"undeclared at the top", `{"id":"1","surprise":1}`, false},
		{"undeclared in an array item", `{"items":[{"id":"2","surprise":1}]}`, false},
		{"undeclared where additionalProperties is absent", `{"open":{"a":1},"other":1}`, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := s.ValidateResponse("GET /x", 200, hdr, []byte(tt.body))
			if tt.ok && err != nil {
				t.Fatalf("rejected: %v", err)
			}
			if !tt.ok && (err == nil || !strings.Contains(err.Error(), "is not declared in the spec")) {
				t.Fatalf("error = %v, want an undeclared property", err)
			}
		})
	}
}

func TestParseRejectsExamplesWithUndeclaredProperties(t *testing.T) {
	_, err := Parse([]byte(`{"openapi":"3.1.0","info":{"title":"t","version":"1"},"paths":{"/a":{"get":{"operationId":"a","responses":{"200":{"description":"ok","content":{"application/json":{
		"schema":{"type":"object","properties":{"nextCursor":{"type":"string"}}},"example":{"nextcursor":"x"}}}}}}}}}`))
	if err == nil || !strings.Contains(err.Error(), "property nextcursor is not declared") {
		t.Fatalf("Parse error = %v, want the misspelt example property", err)
	}
}

func TestValidatorErrorsNameTheInstancePath(t *testing.T) {
	s := mustParse(t, schemaSpec(`{"properties":{"runs":{"items":{"properties":{"startedAt":{"type":"string"}}}}}}`))
	err := s.ValidateResponse("GET /x", 200, http.Header{"Content-Type": {"application/json"}}, []byte(`{"runs":[{"startedAt":1}]}`))
	if err == nil || !strings.Contains(err.Error(), "runs[0].startedAt") {
		t.Fatalf("error = %v, want it to name runs[0].startedAt", err)
	}
}

func TestParseRejects(t *testing.T) {
	tests := []struct {
		name, doc, want string
	}{
		{"unknown keyword", schemaSpec(`{"patternProperties":{}}`), `unsupported schema keyword "patternProperties"`},
		{"unknown format", schemaSpec(`{"type":"string","format":"uuid"}`), `unsupported format "uuid"`},
		{"unresolved ref", schemaSpec(`{"$ref":"#/components/schemas/Nope"}`), `does not resolve`},
		{"remote ref", schemaSpec(`{"$ref":"other.yaml#/X"}`), `is not local`},
		{"openapi 3.0", strings.Replace(schemaSpec(`{}`), `3.1.0`, `3.0.3`, 1), `must start with 3.1`},
		{"duplicate operationId", `{"openapi":"3.1.0","info":{"title":"t","version":"1"},"paths":{
			"/a":{"get":{"operationId":"x","responses":{"200":{"description":"ok"}}}},
			"/b":{"get":{"operationId":"x","responses":{"200":{"description":"ok"}}}}}}`, `operationId "x" is also used`},
		{"undeclared path parameter", `{"openapi":"3.1.0","info":{"title":"t","version":"1"},"paths":{
			"/a/{id}":{"get":{"operationId":"a","responses":{"200":{"description":"ok"}}}}}}`, `path placeholders [id] differ`},
		{"non-numeric status", `{"openapi":"3.1.0","info":{"title":"t","version":"1"},"paths":{
			"/a":{"get":{"operationId":"a","responses":{"default":{"description":"ok"}}}}}}`, `not a three-digit status code`},
		{"non-JSON content", `{"openapi":"3.1.0","info":{"title":"t","version":"1"},"paths":{
			"/a":{"get":{"operationId":"a","responses":{"200":{"description":"ok","content":{"text/plain":{}}}}}}}}`, `is not application/json`},
		{"example violating its schema", `{"openapi":"3.1.0","info":{"title":"t","version":"1"},"paths":{
			"/a":{"get":{"operationId":"a","responses":{"200":{"description":"ok","content":{"application/json":{
			"schema":{"type":"integer"},"example":"x"}}}}}}}}`, `example does not match its schema`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Parse([]byte(tt.doc))
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("Parse error = %v, want it to contain %q", err, tt.want)
			}
		})
	}
}

func TestValidateResponseRules(t *testing.T) {
	s := mustParse(t, `{"openapi":"3.1.0","info":{"title":"t","version":"1"},"paths":{
		"/a":{"get":{"operationId":"a","responses":{"200":{"description":"ok","content":{"application/json":{"schema":{"type":"object"}}}},"204":{"description":"none"}}}}}}`)
	json := http.Header{"Content-Type": {"application/json; charset=utf-8"}}
	tests := []struct {
		name    string
		status  int
		header  http.Header
		body    string
		wantErr string
	}{
		{"valid", 200, json, `{}`, ""},
		{"undocumented status", 500, json, `{}`, "status 500 is not documented"},
		{"body without content", 204, nil, `{}`, "documented without content"},
		{"empty body without content", 204, nil, ``, ""},
		{"wrong content type", 200, http.Header{"Content-Type": {"text/plain"}}, `{}`, "Content-Type"},
		{"trailing data", 200, json, `{} {}`, "trailing data"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := s.ValidateResponse("GET /a", tt.status, tt.header, []byte(tt.body))
			if tt.wantErr == "" && err != nil || tt.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tt.wantErr)) {
				t.Fatalf("error = %v, want %q", err, tt.wantErr)
			}
		})
	}
}

func TestDiffRoutes(t *testing.T) {
	s := mustParse(t, `{"openapi":"3.1.0","info":{"title":"t","version":"1"},"paths":{
		"/a":{"get":{"operationId":"a","responses":{"200":{"description":"ok"}}}},
		"/b":{"post":{"operationId":"b","responses":{"200":{"description":"ok"}}}}}}`)
	got := diffRoutes(s, []string{"GET /a", "GET /zzz"})
	want := []string{"operation POST /b has no route", "route GET /zzz has no operation in the spec"}
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("diffRoutes = %q, want %q", got, want)
	}
	if got := diffRoutes(s, []string{"GET /a", "POST /b"}); len(got) != 0 {
		t.Fatalf("diffRoutes = %q, want none", got)
	}
}

func TestSubsetKeepsOnlyAcceptedOperations(t *testing.T) {
	s := mustParse(t, `{"openapi":"3.1.0","info":{"title":"t","version":"1"},"paths":{
		"/a":{"get":{"operationId":"a","responses":{"200":{"description":"ok"}}}},
		"/b":{"post":{"operationId":"b","responses":{"200":{"description":"ok"}}}}}}`)
	sub := s.Subset(func(op Operation) bool { return op.Path == "/a" })

	ops := sub.Operations()
	if len(ops) != 1 || ops[0].Pattern() != "GET /a" {
		t.Fatalf("Operations() = %+v, want only GET /a", ops)
	}
	if got := diffRoutes(sub, []string{"GET /a"}); len(got) != 0 {
		t.Fatalf("diffRoutes = %q, want none: POST /b is not part of the subset", got)
	}
	if got := diffRoutes(sub, []string{"GET /a", "POST /b"}); len(got) != 1 || !strings.Contains(got[0], "route POST /b has no operation") {
		t.Fatalf("diffRoutes = %q, want POST /b reported as a route without an operation", got)
	}
	if len(s.Operations()) != 2 {
		t.Fatal("Subset changed the original spec")
	}
}

func TestSecurityOfOperations(t *testing.T) {
	const operations = `"paths":{
		"/a":{"get":{"operationId":"a","responses":{"200":{"description":"ok"}}}},
		"/b":{"get":{"operationId":"b","security":[{"other":[]}],"responses":{"200":{"description":"ok"}}}},
		"/c":{"get":{"operationId":"c","security":[],"responses":{"200":{"description":"ok"}}}}}`
	const schemes = `"components":{"securitySchemes":{"token":{"type":"http","scheme":"bearer"},"other":{"type":"http","scheme":"basic"}}}`
	s := mustParse(t, `{"openapi":"3.1.0","info":{"title":"t","version":"1"},"security":[{"token":[]}],`+operations+`,`+schemes+`}`)

	got := map[string][]string{}
	for _, op := range s.Operations() {
		got[op.Path] = op.Security
	}
	want := map[string][]string{"/a": {"token"}, "/b": {"other"}, "/c": nil}
	for path, names := range want {
		if strings.Join(got[path], ",") != strings.Join(names, ",") {
			t.Errorf("Security of %s = %v, want %v: an operation's own security replaces the root's", path, got[path], names)
		}
	}

	_, err := Parse([]byte(`{"openapi":"3.1.0","info":{"title":"t","version":"1"},"security":[{"missing":[]}],` + operations + `,` + schemes + `}`))
	if err == nil || !strings.Contains(err.Error(), `security scheme "missing" is not in components.securitySchemes`) {
		t.Fatalf("Parse error = %v, want the undeclared scheme named", err)
	}
}

func TestSamplePath(t *testing.T) {
	tests := []struct{ pattern, method, path string }{
		{"GET /v1/runs/{runId}", "GET", "/v1/runs/11111111-1111-1111-1111-111111111111"},
		{"POST /v1/workers/{workerId}/tasks/{taskId}/result", "POST", "/v1/workers/11111111-1111-1111-1111-111111111111/tasks/11111111-1111-1111-1111-111111111111/result"},
		{"GET /v1/runs", "GET", "/v1/runs"},
	}
	for _, tt := range tests {
		if method, path := SamplePath(tt.pattern); method != tt.method || path != tt.path {
			t.Errorf("SamplePath(%q) = %s %s, want %s %s", tt.pattern, method, path, tt.method, tt.path)
		}
	}
}
