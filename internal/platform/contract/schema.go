package contract

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"time"
	"unicode/utf8"
)

// annotations never affect validation.
var annotations = map[string]bool{
	"description": true, "title": true, "default": true, "example": true, "examples": true,
	"deprecated": true, "discriminator": true, "readOnly": true, "writeOnly": true,
}

// checkSchema reports every keyword of the schema tree that the validator does not implement, every
// $ref that does not resolve and every pattern or format it cannot use. ptr is the JSON pointer of schema.
func (s *Spec) checkSchema(schema any, ptr string) []error {
	m, ok := schema.(map[string]any)
	if !ok {
		return []error{fmt.Errorf("%s: schema is not an object", ptr)}
	}
	var errs []error
	for _, k := range sortedKeys(m) {
		kptr := ptr + "/" + escapePointer(k)
		switch k {
		case "$ref":
			ref, _ := m[k].(string)
			if _, err := s.resolve(ref); err != nil {
				errs = append(errs, fmt.Errorf("%s: %w", kptr, err))
			}
		case "type", "required", "enum", "const", "minLength", "maxLength", "minimum", "maximum", "minItems", "maxItems", "uniqueItems":
		case "pattern":
			p, _ := m[k].(string)
			if _, err := regexp.Compile(p); err != nil {
				errs = append(errs, fmt.Errorf("%s: %w", kptr, err))
			}
		case "format":
			if f, _ := m[k].(string); f != "date-time" {
				errs = append(errs, fmt.Errorf("%s: unsupported format %q", kptr, f))
			}
		case "properties":
			props, _ := m[k].(map[string]any)
			for _, name := range sortedKeys(props) {
				errs = append(errs, s.checkSchema(props[name], kptr+"/"+escapePointer(name))...)
			}
		case "items":
			errs = append(errs, s.checkSchema(m[k], kptr)...)
		case "additionalProperties":
			if _, isBool := m[k].(bool); !isBool {
				errs = append(errs, s.checkSchema(m[k], kptr)...)
			}
		case "allOf", "oneOf", "anyOf":
			list, _ := m[k].([]any)
			for i, sub := range list {
				errs = append(errs, s.checkSchema(sub, kptr+"/"+strconv.Itoa(i))...)
			}
		default:
			if !annotations[k] {
				errs = append(errs, fmt.Errorf("%s: unsupported schema keyword %q", ptr, k))
			}
		}
	}
	return errs
}

// validate checks instance (decoded with json.Number) against schema. ptr is the schema's JSON pointer and
// path the instance's location, both only for messages.
func (s *Spec) validate(schema map[string]any, ptr string, instance any, path string) error {
	var errs []error
	fail := func(format string, a ...any) {
		errs = append(errs, fmt.Errorf("%s: %s", location(path), fmt.Sprintf(format, a...)))
	}
	for _, k := range sortedKeys(schema) {
		v := schema[k]
		switch k {
		case "$ref":
			ref, _ := v.(string)
			target, err := s.deref(map[string]any{"$ref": ref})
			if err != nil {
				fail("%v", err)
				continue
			}
			if err := s.validate(target, ref, instance, path); err != nil {
				errs = append(errs, err)
			}
		case "type":
			if !typeAllowed(v, instance) {
				fail("is %s, want %v", kindOf(instance), v)
			}
		case "enum":
			list, _ := v.([]any)
			if !slices.ContainsFunc(list, func(e any) bool { return reflect.DeepEqual(e, instance) }) {
				fail("%v is not one of %v", instance, list)
			}
		case "const":
			if !reflect.DeepEqual(v, instance) {
				fail("%v is not %v", instance, v)
			}
		case "required":
			if obj, ok := instance.(map[string]any); ok {
				names, _ := v.([]any)
				for _, n := range names {
					if name, _ := n.(string); !hasKey(obj, name) {
						fail("%s is required", name)
					}
				}
			}
		case "properties":
			obj, ok := instance.(map[string]any)
			props, _ := v.(map[string]any)
			if !ok {
				continue
			}
			for _, name := range sortedKeys(props) {
				if val, present := obj[name]; present {
					errs = appendSub(errs, s, props[name], ptr+"/properties/"+escapePointer(name), val, join(path, name))
				}
			}
		case "additionalProperties":
			obj, ok := instance.(map[string]any)
			if !ok {
				continue
			}
			props, _ := schema["properties"].(map[string]any)
			for _, name := range sortedKeys(obj) {
				if hasKey(props, name) {
					continue
				}
				if allowed, isBool := v.(bool); isBool {
					if !allowed {
						fail("property %s is not allowed", name)
					}
					continue
				}
				errs = appendSub(errs, s, v, ptr+"/additionalProperties", obj[name], join(path, name))
			}
		case "items":
			if list, ok := instance.([]any); ok {
				for i, item := range list {
					errs = appendSub(errs, s, v, ptr+"/items", item, path+"["+strconv.Itoa(i)+"]")
				}
			}
		case "allOf":
			list, _ := v.([]any)
			for i, sub := range list {
				errs = appendSub(errs, s, sub, ptr+"/allOf/"+strconv.Itoa(i), instance, path)
			}
		case "oneOf", "anyOf":
			list, _ := v.([]any)
			matches := 0
			for i, sub := range list {
				if s.validateAny(sub, ptr+"/"+k+"/"+strconv.Itoa(i), instance, path) == nil {
					matches++
				}
			}
			if k == "oneOf" && matches != 1 || k == "anyOf" && matches == 0 {
				fail("matches %d of the %s schemas", matches, k)
			}
		case "pattern":
			if str, ok := instance.(string); ok {
				re, err := regexp.Compile(v.(string))
				if err != nil {
					fail("pattern: %v", err)
				} else if !re.MatchString(str) {
					fail("%q does not match %s", str, v)
				}
			}
		case "minLength", "maxLength":
			if str, ok := instance.(string); ok {
				n, limit := utf8.RuneCountInString(str), number(v)
				if k == "minLength" && float64(n) < limit || k == "maxLength" && float64(n) > limit {
					fail("length %d violates %s %v", n, k, v)
				}
			}
		case "minimum", "maximum":
			if n, ok := instance.(json.Number); ok {
				f, _ := strconv.ParseFloat(string(n), 64)
				if k == "minimum" && f < number(v) || k == "maximum" && f > number(v) {
					fail("%s violates %s %v", n, k, v)
				}
			}
		case "minItems", "maxItems":
			if list, ok := instance.([]any); ok {
				n, limit := float64(len(list)), number(v)
				if k == "minItems" && n < limit || k == "maxItems" && n > limit {
					fail("%d items violate %s %v", len(list), k, v)
				}
			}
		case "uniqueItems":
			if list, ok := instance.([]any); ok && v == true {
				for i := range list {
					for j := i + 1; j < len(list); j++ {
						if reflect.DeepEqual(list[i], list[j]) {
							fail("items %d and %d are equal", i, j)
						}
					}
				}
			}
		case "format":
			if f, _ := v.(string); f != "date-time" {
				fail("unsupported format %q at %s/format", f, ptr)
			} else if str, ok := instance.(string); ok {
				if _, err := time.Parse(time.RFC3339Nano, str); err != nil {
					fail("%q is not a date-time", str)
				}
			}
		default:
			if !annotations[k] {
				fail("unsupported schema keyword %q at %s", k, ptr)
			}
		}
	}
	return errors.Join(errs...)
}

// validateAny validates against a subschema that may be a $ref object.
func (s *Spec) validateAny(schema any, ptr string, instance any, path string) error {
	m, ok := schema.(map[string]any)
	if !ok {
		return fmt.Errorf("%s: schema is not an object", ptr)
	}
	return s.validate(m, ptr, instance, path)
}

func appendSub(errs []error, s *Spec, schema any, ptr string, instance any, path string) []error {
	if err := s.validateAny(schema, ptr, instance, path); err != nil {
		return append(errs, err)
	}
	return errs
}

func join(path, name string) string {
	if path == "" {
		return name
	}
	return path + "." + name
}

func hasKey(m map[string]any, k string) bool {
	_, ok := m[k]
	return ok
}

func number(v any) float64 {
	n, _ := v.(json.Number)
	f, _ := strconv.ParseFloat(string(n), 64)
	return f
}

func typeAllowed(typ, instance any) bool {
	switch t := typ.(type) {
	case string:
		return isType(t, instance)
	case []any:
		return slices.ContainsFunc(t, func(e any) bool { name, _ := e.(string); return isType(name, instance) })
	}
	return false
}

func isType(name string, v any) bool {
	switch name {
	case "object":
		_, ok := v.(map[string]any)
		return ok
	case "array":
		_, ok := v.([]any)
		return ok
	case "string":
		_, ok := v.(string)
		return ok
	case "boolean":
		_, ok := v.(bool)
		return ok
	case "null":
		return v == nil
	case "number":
		_, ok := v.(json.Number)
		return ok
	case "integer":
		n, ok := v.(json.Number)
		if !ok {
			return false
		}
		f, err := strconv.ParseFloat(string(n), 64)
		return err == nil && !math.IsInf(f, 0) && f == math.Trunc(f)
	}
	return false
}

func kindOf(v any) string {
	switch v.(type) {
	case map[string]any:
		return "an object"
	case []any:
		return "an array"
	case string:
		return "a string"
	case bool:
		return "a boolean"
	case json.Number:
		return "a number"
	}
	return "null"
}

// members returns the schema and every schema it composes through $ref, allOf, oneOf and anyOf.
func (s *Spec) members(schema map[string]any, depth int) []map[string]any {
	out := []map[string]any{schema}
	if depth > 32 {
		return out
	}
	if ref, ok := schema["$ref"].(string); ok {
		if target, err := s.deref(map[string]any{"$ref": ref}); err == nil {
			out = append(out, s.members(target, depth+1)...)
		}
	}
	for _, keyword := range []string{"allOf", "oneOf", "anyOf"} {
		list, _ := schema[keyword].([]any)
		for _, sub := range list {
			if m, ok := sub.(map[string]any); ok {
				out = append(out, s.members(m, depth+1)...)
			}
		}
	}
	return out
}

// undeclared reports the properties of instance that its schema does not declare. JSON Schema leaves
// objects open, which would let a handler rename an optional field or add an undocumented one without
// failing the contract test, so responses and examples are held to what the spec lists. An object schema
// that declares no property (free-form data) or sets additionalProperties is not checked, and the
// properties a schema gets through $ref, allOf, oneOf or anyOf count as declared.
func (s *Spec) undeclared(schema map[string]any, instance any, path string) []error {
	members := s.members(schema, 0)
	var errs []error
	switch v := instance.(type) {
	case map[string]any:
		declared := map[string]bool{}
		open := false
		for _, m := range members {
			props, _ := m["properties"].(map[string]any)
			for name := range props {
				declared[name] = true
			}
			if hasKey(m, "additionalProperties") {
				open = true
			}
		}
		for _, name := range sortedKeys(v) {
			if len(declared) > 0 && !open && !declared[name] {
				errs = append(errs, fmt.Errorf("%s: property %s is not declared in the spec", location(path), name))
			}
			for _, m := range members {
				props, _ := m["properties"].(map[string]any)
				if sub, ok := props[name].(map[string]any); ok {
					errs = append(errs, s.undeclared(sub, v[name], join(path, name))...)
				}
			}
		}
	case []any:
		for i, item := range v {
			for _, m := range members {
				if sub, ok := m["items"].(map[string]any); ok {
					errs = append(errs, s.undeclared(sub, item, path+"["+strconv.Itoa(i)+"]")...)
				}
			}
		}
	}
	return errs
}

// location names the instance path of a message; the root is the body.
func location(path string) string {
	if path == "" {
		return "body"
	}
	return path
}
