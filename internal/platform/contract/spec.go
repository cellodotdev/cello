// Package contract checks HTTP handlers against the OpenAPI 3.1 files in docs/protocol using the standard
// library only (ADR-0010). It implements the subset of JSON Schema those files use and fails on any other
// keyword, so a spec cannot silently go unvalidated.
package contract

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// Spec is a parsed OpenAPI document.
type Spec struct {
	doc map[string]any
	ops map[string]*operation // by pattern
}

// Operation is one method and path of the spec.
type Operation struct {
	Method, Path, ID string
	Statuses         []int
	// Security is the sorted names of the security schemes the operation requires: its own security
	// requirements, else the document's.
	Security []string
}

// Pattern is the http.ServeMux pattern of the operation, e.g. "GET /v1/runs/{runId}".
func (o Operation) Pattern() string { return o.Method + " " + o.Path }

type operation struct {
	Operation
	responses map[string]any
}

var (
	pathItemKeys = map[string]bool{"get": true, "put": true, "post": true, "delete": true, "patch": true,
		"parameters": true, "summary": true, "description": true}
	methodKeys  = []string{"get", "put", "post", "delete", "patch"}
	placeholder = regexp.MustCompile(`\{([^}]+)\}`)
	statusCode  = regexp.MustCompile(`^[0-9]{3}$`)
)

const jsonMedia = "application/json"

// Parse reads the JSON form of an OpenAPI document and returns every structural problem it has, joined.
func Parse(doc []byte) (*Spec, error) {
	var root map[string]any
	dec := json.NewDecoder(bytes.NewReader(doc))
	dec.UseNumber()
	if err := dec.Decode(&root); err != nil {
		return nil, fmt.Errorf("contract: decode spec: %w", err)
	}
	s := &Spec{doc: root, ops: map[string]*operation{}}
	errs := s.checkHeader()
	errs = append(errs, s.checkComponents()...)
	errs = append(errs, s.checkPaths()...)
	if err := errors.Join(errs...); err != nil {
		return nil, fmt.Errorf("contract: invalid spec: %w", err)
	}
	return s, nil
}

// Operations returns the operations sorted by pattern.
func (s *Spec) Operations() []Operation {
	out := make([]Operation, 0, len(s.ops))
	for _, op := range s.ops {
		out = append(out, op.Operation)
	}
	slices.SortFunc(out, func(a, b Operation) int { return strings.Compare(a.Pattern(), b.Pattern()) })
	return out
}

// Subset returns the spec restricted to the operations keep accepts, for a module that serves part of a file.
func (s *Spec) Subset(keep func(Operation) bool) *Spec {
	ops := make(map[string]*operation, len(s.ops))
	for pattern, op := range s.ops {
		if keep(op.Operation) {
			ops[pattern] = op
		}
	}
	return &Spec{doc: s.doc, ops: ops}
}

func (s *Spec) checkHeader() []error {
	var errs []error
	if v, _ := s.doc["openapi"].(string); !strings.HasPrefix(v, "3.1") {
		errs = append(errs, fmt.Errorf("openapi must start with 3.1, got %q", v))
	}
	info, _ := s.doc["info"].(map[string]any)
	for _, k := range []string{"title", "version"} {
		if v, _ := info[k].(string); v == "" {
			errs = append(errs, fmt.Errorf("info.%s is required", k))
		}
	}
	if paths, _ := s.doc["paths"].(map[string]any); len(paths) == 0 {
		errs = append(errs, errors.New("paths is empty"))
	}
	return errs
}

func (s *Spec) checkComponents() []error {
	components, _ := s.doc["components"].(map[string]any)
	var errs []error
	for _, section := range []string{"schemas", "parameters", "responses", "requestBodies"} {
		entries, _ := components[section].(map[string]any)
		for _, name := range sortedKeys(entries) {
			ptr := "#/components/" + section + "/" + escapePointer(name)
			switch section {
			case "schemas":
				errs = append(errs, s.checkSchema(entries[name], ptr)...)
			case "parameters":
				errs = append(errs, s.checkParameter(entries[name], ptr)...)
			case "responses", "requestBodies":
				errs = append(errs, s.checkBody(entries[name], ptr)...)
			}
		}
	}
	return errs
}

func (s *Spec) checkPaths() []error {
	paths, _ := s.doc["paths"].(map[string]any)
	var errs []error
	ids := map[string]string{} // operationId -> pattern
	for _, path := range sortedKeys(paths) {
		ptr := "#/paths/" + escapePointer(path)
		item, ok := paths[path].(map[string]any)
		if !ok {
			errs = append(errs, fmt.Errorf("%s: path item is not an object", ptr))
			continue
		}
		for _, k := range sortedKeys(item) {
			if !pathItemKeys[k] {
				errs = append(errs, fmt.Errorf("%s: unsupported path item key %q", ptr, k))
			}
		}
		shared, perr := s.checkParameters(item["parameters"], ptr+"/parameters")
		errs = append(errs, perr...)
		for _, method := range methodKeys {
			raw, ok := item[method]
			if !ok {
				continue
			}
			errs = append(errs, s.checkOperation(path, method, raw, shared, ids, ptr+"/"+method)...)
		}
	}
	return errs
}

// checkParameters validates a parameter list and returns the names of its required path parameters.
func (s *Spec) checkParameters(list any, ptr string) (pathParams []string, errs []error) {
	items, _ := list.([]any)
	for i, raw := range items {
		p := ptr + "/" + strconv.Itoa(i)
		errs = append(errs, s.checkParameter(raw, p)...)
		param, err := s.deref(raw)
		if err != nil {
			continue
		}
		if in, _ := param["in"].(string); in == "path" {
			if required, _ := param["required"].(bool); required {
				name, _ := param["name"].(string)
				pathParams = append(pathParams, name)
			}
		}
	}
	return pathParams, errs
}

func (s *Spec) checkParameter(raw any, ptr string) []error {
	if ref, ok := refOf(raw); ok {
		if _, err := s.resolve(ref); err != nil {
			return []error{fmt.Errorf("%s: %w", ptr, err)}
		}
		return nil
	}
	param, ok := raw.(map[string]any)
	if !ok {
		return []error{fmt.Errorf("%s: parameter is not an object", ptr)}
	}
	var errs []error
	if name, _ := param["name"].(string); name == "" {
		errs = append(errs, fmt.Errorf("%s: parameter has no name", ptr))
	}
	if in, _ := param["in"].(string); in != "path" && in != "query" && in != "header" {
		errs = append(errs, fmt.Errorf("%s: parameter location %q is not path, query or header", ptr, in))
	}
	if schema, ok := param["schema"]; ok {
		errs = append(errs, s.checkSchema(schema, ptr+"/schema")...)
	}
	return errs
}

func (s *Spec) checkOperation(path, method string, raw any, shared []string, ids map[string]string, ptr string) []error {
	op, ok := raw.(map[string]any)
	if !ok {
		return []error{fmt.Errorf("%s: operation is not an object", ptr)}
	}
	var errs []error
	pattern := strings.ToUpper(method) + " " + path
	id, _ := op["operationId"].(string)
	switch {
	case id == "":
		errs = append(errs, fmt.Errorf("%s: operationId is required", ptr))
	case ids[id] != "":
		errs = append(errs, fmt.Errorf("%s: operationId %q is also used by %s", ptr, id, ids[id]))
	default:
		ids[id] = pattern
	}

	own, perr := s.checkParameters(op["parameters"], ptr+"/parameters")
	errs = append(errs, perr...)
	declared := slices.Sorted(slices.Values(append(slices.Clone(shared), own...)))
	var wanted []string
	for _, m := range placeholder.FindAllStringSubmatch(path, -1) {
		wanted = append(wanted, m[1])
	}
	slices.Sort(wanted)
	if !slices.Equal(wanted, declared) {
		errs = append(errs, fmt.Errorf("%s: path placeholders %v differ from the required path parameters %v", ptr, wanted, declared))
	}

	if body, ok := op["requestBody"]; ok {
		errs = append(errs, s.checkBody(body, ptr+"/requestBody")...)
	}
	responses, _ := op["responses"].(map[string]any)
	if len(responses) == 0 {
		errs = append(errs, fmt.Errorf("%s: responses is empty", ptr))
	}
	var statuses []int
	for _, code := range sortedKeys(responses) {
		if !statusCode.MatchString(code) {
			errs = append(errs, fmt.Errorf("%s/responses: %q is not a three-digit status code", ptr, code))
			continue
		}
		n, _ := strconv.Atoi(code)
		statuses = append(statuses, n)
		errs = append(errs, s.checkBody(responses[code], ptr+"/responses/"+code)...)
	}
	security, serrs := s.operationSecurity(op, ptr)
	errs = append(errs, serrs...)
	s.ops[pattern] = &operation{
		Operation: Operation{Method: strings.ToUpper(method), Path: path, ID: id, Statuses: statuses, Security: security},
		responses: responses,
	}
	return errs
}

// operationSecurity returns the scheme names op requires and reports names missing from components.securitySchemes.
func (s *Spec) operationSecurity(op map[string]any, ptr string) ([]string, []error) {
	requirements, ok := op["security"]
	if !ok {
		requirements = s.doc["security"]
	}
	components, _ := s.doc["components"].(map[string]any)
	schemes, _ := components["securitySchemes"].(map[string]any)
	var names []string
	var errs []error
	list, _ := requirements.([]any)
	for _, requirement := range list {
		object, _ := requirement.(map[string]any)
		for _, name := range sortedKeys(object) {
			if _, ok := schemes[name]; !ok {
				errs = append(errs, fmt.Errorf("%s: security scheme %q is not in components.securitySchemes", ptr, name))
			}
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return slices.Compact(names), errs
}

// checkBody validates a response or request body object: its media types, schemas and examples.
func (s *Spec) checkBody(raw any, ptr string) []error {
	if ref, ok := refOf(raw); ok {
		if _, err := s.resolve(ref); err != nil {
			return []error{fmt.Errorf("%s: %w", ptr, err)}
		}
		return nil
	}
	body, ok := raw.(map[string]any)
	if !ok {
		return []error{fmt.Errorf("%s: not an object", ptr)}
	}
	content, ok := body["content"]
	if !ok {
		return nil
	}
	media, ok := content.(map[string]any)
	if !ok {
		return []error{fmt.Errorf("%s/content: not an object", ptr)}
	}
	var errs []error
	for _, typ := range sortedKeys(media) {
		mptr := ptr + "/content/" + escapePointer(typ)
		if typ != jsonMedia {
			errs = append(errs, fmt.Errorf("%s: media type %q is not %s", mptr, typ, jsonMedia))
			continue
		}
		errs = append(errs, s.checkMedia(media[typ], mptr)...)
	}
	return errs
}

func (s *Spec) checkMedia(raw any, ptr string) []error {
	media, ok := raw.(map[string]any)
	if !ok {
		return []error{fmt.Errorf("%s: not an object", ptr)}
	}
	schema, hasSchema := media["schema"]
	var errs []error
	if hasSchema {
		if serrs := s.checkSchema(schema, ptr+"/schema"); len(serrs) > 0 {
			return serrs // examples cannot be judged against an invalid schema
		}
	}
	if !hasSchema {
		return nil
	}
	if example, ok := media["example"]; ok {
		errs = append(errs, s.checkExample(schema, example, ptr+"/example")...)
	}
	examples, _ := media["examples"].(map[string]any)
	for _, name := range sortedKeys(examples) {
		entry, _ := examples[name].(map[string]any)
		if value, ok := entry["value"]; ok {
			errs = append(errs, s.checkExample(schema, value, ptr+"/examples/"+escapePointer(name)+"/value")...)
		}
	}
	return errs
}

func (s *Spec) checkExample(schema, example any, ptr string) []error {
	m, err := s.deref(schema)
	if err != nil {
		return []error{fmt.Errorf("%s: %w", ptr, err)}
	}
	// Round-trip so that numbers are json.Number like in decoded response bodies.
	raw, err := json.Marshal(example)
	if err != nil {
		return []error{fmt.Errorf("%s: %w", ptr, err)}
	}
	instance, err := decodeJSON(raw)
	if err != nil {
		return []error{fmt.Errorf("%s: %w", ptr, err)}
	}
	if err := errors.Join(s.validate(m, "", instance, ""), errors.Join(s.undeclared(m, instance, "")...)); err != nil {
		return []error{fmt.Errorf("%s: example does not match its schema: %w", ptr, err)}
	}
	return nil
}

// refOf returns the target of a {"$ref": ...} object.
func refOf(v any) (string, bool) {
	m, ok := v.(map[string]any)
	if !ok {
		return "", false
	}
	ref, ok := m["$ref"].(string)
	return ref, ok
}

// resolve follows a local reference such as #/components/schemas/Run.
func (s *Spec) resolve(ref string) (any, error) {
	rest, ok := strings.CutPrefix(ref, "#/")
	if !ok {
		return nil, fmt.Errorf("$ref %q is not local", ref)
	}
	var cur any = s.doc
	for part := range strings.SplitSeq(rest, "/") {
		part = strings.ReplaceAll(strings.ReplaceAll(part, "~1", "/"), "~0", "~")
		m, ok := cur.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("$ref %q does not resolve", ref)
		}
		if cur, ok = m[part]; !ok {
			return nil, fmt.Errorf("$ref %q does not resolve", ref)
		}
	}
	return cur, nil
}

// deref returns the object behind v, following $ref chains.
func (s *Spec) deref(v any) (map[string]any, error) {
	for range 16 {
		ref, isRef := refOf(v)
		if !isRef {
			m, ok := v.(map[string]any)
			if !ok {
				return nil, errors.New("not an object")
			}
			return m, nil
		}
		target, err := s.resolve(ref)
		if err != nil {
			return nil, err
		}
		v = target
	}
	return nil, errors.New("$ref chain is too deep")
}

func decodeJSON(raw []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, fmt.Errorf("decode JSON: %w", err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("decode JSON: trailing data")
	}
	return v, nil
}

func sortedKeys(m map[string]any) []string {
	return slices.Sorted(maps.Keys(m))
}

func escapePointer(s string) string {
	return strings.ReplaceAll(strings.ReplaceAll(s, "~", "~0"), "/", "~1")
}
