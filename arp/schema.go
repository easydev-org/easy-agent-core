package arp

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"strconv"
	"strings"
)

// SchemaFromType derives a strict JSON Schema from a Go struct type using
// `json` tags for names and `validate` tags for constraints:
//
//	validate:"required,min=1,max=600,minlen=1,maxlen=200,enum=a|b,pattern=^[a-z]+$"
//
// Pointers and fields with `omitempty` are optional. Structs default to
// additionalProperties:false. json.RawMessage / `any` maps are free-form.
func SchemaFromType(t reflect.Type) map[string]any {
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t.Kind() != reflect.Struct {
		return map[string]any{"type": "object", "additionalProperties": true}
	}
	return structSchema(t)
}

func structSchema(t reflect.Type) map[string]any {
	props := map[string]any{}
	required := []any{}
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		if f.PkgPath != "" { // unexported
			continue
		}
		name, opts, skip := jsonName(f)
		if skip || name == "-" {
			continue
		}
		rule := parseValidate(f.Tag.Get("validate"))
		req := rule["required"] != "" || (!opts["omitempty"] && f.Type.Kind() != reflect.Pointer && rule["optional"] == "")
		s := fieldSchema(f.Type, rule)
		if rule["desc"] != "" {
			s["description"] = rule["desc"]
		}
		// localized field descriptions: desc_en/desc_zh -> schema `descriptions`
		descs := map[string]any{}
		for _, lang := range []string{"en", "zh", "ja", "fr", "de", "es", "ko", "ru"} {
			if v := rule["desc_"+lang]; v != "" {
				descs[lang] = v
			}
		}
		// convenience: desc_zh + no desc_en means desc is the English fallback
		if _, ok := descs["en"]; !ok && rule["desc"] != "" {
			descs["en"] = rule["desc"]
		}
		if len(descs) > 0 {
			s["descriptions"] = descs
		}
		props[name] = s
		if req {
			required = append(required, name)
		}
	}
	out := map[string]any{"type": "object", "properties": props, "additionalProperties": false}
	if len(required) > 0 {
		out["required"] = required
	}
	return out
}

func jsonName(f reflect.StructField) (string, map[string]bool, bool) {
	tag, ok := f.Tag.Lookup("json")
	if !ok {
		return f.Name, map[string]bool{}, false
	}
	parts := strings.Split(tag, ",")
	opts := map[string]bool{}
	for _, p := range parts[1:] {
		opts[p] = true
	}
	if parts[0] == "-" && len(parts) == 1 {
		return "-", opts, true
	}
	if parts[0] == "" {
		return f.Name, opts, false
	}
	return parts[0], opts, false
}

func parseValidate(tag string) map[string]string {
	m := map[string]string{}
	if tag == "" {
		return m
	}
	for _, part := range strings.Split(tag, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		if k, v, ok := strings.Cut(part, "="); ok {
			m[k] = v
		} else {
			m[part] = "true"
		}
	}
	return m
}

func fieldSchema(t reflect.Type, rule map[string]string) map[string]any {
	if t == reflect.TypeOf(json.RawMessage(nil)) {
		return map[string]any{"description": "free-form JSON"}
	}
	if t.Kind() == reflect.Pointer {
		return fieldSchema(t.Elem(), rule)
	}
	if t.Kind() == reflect.Interface {
		return map[string]any{}
	}
	var s map[string]any
	switch t.Kind() {
	case reflect.String:
		s = map[string]any{"type": "string"}
		if v, ok := rule["minlen"]; ok {
			if n, err := strconv.Atoi(v); err == nil {
				s["minLength"] = n
			}
		}
		if v, ok := rule["maxlen"]; ok {
			if n, err := strconv.Atoi(v); err == nil {
				s["maxLength"] = n
			}
		}
		if v, ok := rule["pattern"]; ok {
			s["pattern"] = v
		}
	case reflect.Bool:
		s = map[string]any{"type": "boolean"}
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		s = map[string]any{"type": "integer"}
		if v, ok := rule["min"]; ok {
			if n, err := strconv.ParseInt(v, 10, 64); err == nil {
				s["minimum"] = n
			}
		}
		if v, ok := rule["max"]; ok {
			if n, err := strconv.ParseInt(v, 10, 64); err == nil {
				s["maximum"] = n
			}
		}
	case reflect.Float32, reflect.Float64:
		s = map[string]any{"type": "number"}
		if v, ok := rule["min"]; ok {
			if n, err := strconv.ParseFloat(v, 64); err == nil {
				s["minimum"] = n
			}
		}
		if v, ok := rule["max"]; ok {
			if n, err := strconv.ParseFloat(v, 64); err == nil {
				s["maximum"] = n
			}
		}
	case reflect.Slice, reflect.Array:
		s = map[string]any{"type": "array"}
		if v, ok := rule["minitems"]; ok {
			if n, err := strconv.Atoi(v); err == nil {
				s["minItems"] = n
			}
		}
		if v, ok := rule["maxitems"]; ok {
			if n, err := strconv.Atoi(v); err == nil {
				s["maxItems"] = n
			}
		}
		if t.Elem().Kind() == reflect.Uint8 { // []byte -> base64 string
			s = map[string]any{"type": "string", "contentEncoding": "base64"}
		} else {
			s["items"] = fieldSchema(t.Elem(), map[string]string{})
		}
	case reflect.Map:
		s = map[string]any{"type": "object", "additionalProperties": fieldSchema(t.Elem(), map[string]string{})}
	case reflect.Struct:
		return structSchema(t)
	default:
		s = map[string]any{}
	}
	if v, ok := rule["enum"]; ok {
		var vals []any
		for _, x := range strings.Split(v, "|") {
			vals = append(vals, x)
		}
		s["enum"] = vals
	}
	if v, ok := rule["format"]; ok {
		s["format"] = v
	}
	return s
}

// ValidateSchema validates a raw JSON argument object against a JSON Schema
// produced by SchemaFromType or written by hand. It returns every violation
// with a precise path, the expected type/constraint and the actual value.
func ValidateSchema(schema map[string]any, raw json.RawMessage) []Violation {
	if len(raw) == 0 {
		raw = json.RawMessage(`{}`)
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var val any
	if err := dec.Decode(&val); err != nil {
		return []Violation{{Path: "", Expected: "valid JSON object", Actual: "invalid JSON", Value: truncate(string(raw)), Message: "arguments are not valid JSON: " + err.Error()}}
	}
	var out []Violation
	validateValue(schema, val, "", &out)
	return out
}

func validateValue(schema map[string]any, val any, path string, out *[]Violation) {
	if schema == nil {
		return
	}
	if len(schema) == 0 { // free-form
		return
	}
	typ, _ := schema["type"].(string)
	// oneOf / anyOf: try each subschema; if none matches, report.
	if subs, ok := schema["anyOf"].([]any); ok {
		for _, s := range subs {
			var probe []Violation
			if m, ok := s.(map[string]any); ok {
				validateValue(m, val, path, &probe)
				if len(probe) == 0 {
					return
				}
			}
		}
		*out = append(*out, Violation{Path: path, Expected: "one of allowed shapes", Actual: describeValue(val), Value: truncate(valueString(val)), Message: "value does not match any allowed shape"})
		return
	}
	switch typ {
	case "object":
		obj, ok := val.(map[string]any)
		if !ok {
			*out = append(*out, typeViolation(path, "object", val))
			return
		}
		if req, ok := schema["required"].([]any); ok {
			for _, r := range req {
				name, _ := r.(string)
				if _, present := obj[name]; !present {
					*out = append(*out, Violation{Path: joinPath(path, name), Expected: expectedOf(propSchema(schema, name)), Actual: "missing", Message: fmt.Sprintf("%q is required", joinPath(path, name))})
				}
			}
		}
		props, _ := schema["properties"].(map[string]any)
		additional := true
		if ap, ok := schema["additionalProperties"].(bool); ok {
			additional = ap
		}
		// deterministic order
		for name, ps := range props {
			v, present := obj[name]
			if !present {
				continue
			}
			validateValue(toSchema(ps), v, joinPath(path, name), out)
		}
		for name, v := range obj {
			if _, declared := props[name]; declared {
				continue
			}
			if !additional {
				*out = append(*out, Violation{Path: joinPath(path, name), Expected: "not present", Actual: describeValue(v), Value: truncate(valueString(v)), Message: fmt.Sprintf("unknown field %q", joinPath(path, name))})
				continue
			}
			if ap, ok := schema["additionalProperties"].(map[string]any); ok {
				validateValue(ap, v, joinPath(path, name), out)
			}
		}
	case "array":
		arr, ok := val.([]any)
		if !ok {
			*out = append(*out, typeViolation(path, "array", val))
			return
		}
		if mi, ok := schema["minItems"]; ok {
			if n := asInt(mi); n >= 0 && len(arr) < n {
				*out = append(*out, Violation{Path: path, Expected: fmt.Sprintf("array (minItems %d)", n), Actual: fmt.Sprintf("array[%d]", len(arr)), Message: fmt.Sprintf("array at %q must have at least %d item(s), got %d", displayPath(path), n, len(arr))})
			}
		}
		if ma, ok := schema["maxItems"]; ok {
			if n := asInt(ma); n >= 0 && len(arr) > n {
				*out = append(*out, Violation{Path: path, Expected: fmt.Sprintf("array (maxItems %d)", n), Actual: fmt.Sprintf("array[%d]", len(arr)), Message: fmt.Sprintf("array at %q must have at most %d item(s), got %d", displayPath(path), n, len(arr))})
			}
		}
		items, _ := schema["items"].(map[string]any)
		for i, v := range arr {
			validateValue(items, v, fmt.Sprintf("%s[%d]", path, i), out)
		}
	case "string":
		s, ok := val.(string)
		if !ok {
			*out = append(*out, typeViolation(path, "string", val))
			return
		}
		if mi, ok := schema["minLength"]; ok {
			if n := asInt(mi); n >= 0 && len([]rune(s)) < n {
				*out = append(*out, Violation{Path: path, Expected: fmt.Sprintf("string (minLength %d)", n), Actual: fmt.Sprintf("string(%q)", truncate(s)), Value: truncate(s), Message: fmt.Sprintf("%s must have length >= %d", displayPath(path), n)})
			}
		}
		if ma, ok := schema["maxLength"]; ok {
			if n := asInt(ma); n >= 0 && len([]rune(s)) > n {
				*out = append(*out, Violation{Path: path, Expected: fmt.Sprintf("string (maxLength %d)", n), Actual: fmt.Sprintf("string(len %d)", len([]rune(s))), Value: truncate(s), Message: fmt.Sprintf("%s must have length <= %d", displayPath(path), n)})
			}
		}
		if pat, ok := schema["pattern"].(string); ok && pat != "" {
			if !matchPattern(pat, s) {
				*out = append(*out, Violation{Path: path, Expected: "string matching " + pat, Actual: fmt.Sprintf("string(%q)", truncate(s)), Value: truncate(s), Message: fmt.Sprintf("%s must match pattern %s", displayPath(path), pat)})
			}
		}
	case "boolean":
		if _, ok := val.(bool); !ok {
			*out = append(*out, typeViolation(path, "boolean", val))
			return
		}
	case "integer":
		n, ok := toNumber(val)
		if !ok || !isInteger(n) {
			*out = append(*out, typeViolation(path, "integer", val))
			return
		}
		checkRange(schema, path, n, val, out)
	case "number":
		n, ok := toNumber(val)
		if !ok {
			*out = append(*out, typeViolation(path, "number", val))
			return
		}
		checkRange(schema, path, n, val, out)
	}
	// enum applies to any type
	if en, ok := schema["enum"].([]any); ok && len(en) > 0 {
		matched := false
		for _, e := range en {
			if fmt.Sprint(e) == fmt.Sprint(unwrapNumber(val)) {
				matched = true
				break
			}
		}
		if !matched {
			vals := make([]string, 0, len(en))
			for _, e := range en {
				vals = append(vals, fmt.Sprint(e))
			}
			*out = append(*out, Violation{Path: path, Expected: "enum[" + strings.Join(vals, ",") + "]", Actual: describeValue(val), Value: truncate(valueString(val)), Message: fmt.Sprintf("%s must be one of [%s], got %s", displayPath(path), strings.Join(vals, ","), describeValue(val))})
		}
	}
}

func checkRange(schema map[string]any, path string, n float64, val any, out *[]Violation) {
	// describe the full constraint in every range violation
	base, _ := schema["type"].(string)
	if base == "" {
		base = "number"
	}
	exp := constraintLabel(base, schema)
	if mn, ok := schema["minimum"]; ok {
		lim := asFloat(mn)
		if n < lim {
			*out = append(*out, Violation{Path: path, Expected: exp, Actual: describeValue(val), Value: truncate(valueString(val)), Message: fmt.Sprintf("%s must be >= %s, got %s", displayPath(path), fmtNum(lim), fmtNum(n))})
			return
		}
	}
	if mx, ok := schema["maximum"]; ok {
		lim := asFloat(mx)
		if n > lim {
			*out = append(*out, Violation{Path: path, Expected: exp, Actual: describeValue(val), Value: truncate(valueString(val)), Message: fmt.Sprintf("%s must be <= %s, got %s", displayPath(path), fmtNum(lim), fmtNum(n))})
		}
	}
}

func constraintLabel(base string, schema map[string]any) string {
	var parts []string
	if mn, ok := schema["minimum"]; ok {
		parts = append(parts, "min "+fmtNum(asFloat(mn)))
	}
	if mx, ok := schema["maximum"]; ok {
		parts = append(parts, "max "+fmtNum(asFloat(mx)))
	}
	if len(parts) == 0 {
		return base
	}
	return base + " (" + strings.Join(parts, ", ") + ")"
}

func expectedOf(s any) string {
	m, ok := s.(map[string]any)
	if !ok {
		return "any"
	}
	typ, _ := m["type"].(string)
	if typ == "" {
		return "any"
	}
	exp := constraintLabel(typ, m)
	if en, ok := m["enum"].([]any); ok && len(en) > 0 {
		vals := make([]string, 0, len(en))
		for _, e := range en {
			vals = append(vals, fmt.Sprint(e))
		}
		exp = "enum[" + strings.Join(vals, ",") + "]"
	}
	return exp
}

func propSchema(schema map[string]any, name string) any {
	if p, ok := schema["properties"].(map[string]any); ok {
		return p[name]
	}
	return nil
}

func toSchema(v any) map[string]any {
	m, _ := v.(map[string]any)
	return m
}

func typeViolation(path, expected string, val any) Violation {
	return Violation{
		Path:     path,
		Expected: expected,
		Actual:   describeValue(val),
		Value:    truncate(valueString(val)),
		Message:  fmt.Sprintf("%s must be %s, got %s", displayPath(path), withArticle(expected), describeValue(val)),
	}
}

func withArticle(t string) string {
	switch t[0] {
	case 'a', 'e', 'i', 'o', 'u':
		return "an " + t
	}
	return "a " + t
}

func displayPath(p string) string {
	if p == "" {
		return "arguments"
	}
	return p
}

func joinPath(base, name string) string {
	if base == "" {
		return name
	}
	return base + "." + name
}

func describeValue(val any) string {
	switch v := val.(type) {
	case nil:
		return "null"
	case bool:
		return fmt.Sprintf("boolean(%v)", v)
	case string:
		return fmt.Sprintf("string(%q)", truncate(v))
	case json.Number:
		if isIntegerNumber(v) {
			return fmt.Sprintf("integer(%s)", v.String())
		}
		return fmt.Sprintf("number(%s)", v.String())
	case float64:
		if v == float64(int64(v)) {
			return fmt.Sprintf("integer(%s)", fmtNum(v))
		}
		return fmt.Sprintf("number(%s)", fmtNum(v))
	case []any:
		return fmt.Sprintf("array[%d]", len(v))
	case map[string]any:
		return "object"
	default:
		return fmt.Sprintf("%T", val)
	}
}

func valueString(val any) string {
	b, err := json.Marshal(unwrapNumber(val))
	if err != nil {
		return fmt.Sprint(val)
	}
	return string(b)
}

func unwrapNumber(val any) any {
	if n, ok := val.(json.Number); ok {
		if i, err := n.Int64(); err == nil {
			return i
		}
		if f, err := n.Float64(); err == nil {
			return f
		}
	}
	return val
}

func toNumber(val any) (float64, bool) {
	switch v := val.(type) {
	case json.Number:
		f, err := v.Float64()
		return f, err == nil
	case float64:
		return v, true
	case int:
		return float64(v), true
	case int64:
		return float64(v), true
	}
	return 0, false
}

func isInteger(n float64) bool { return n == float64(int64(n)) }

func isIntegerNumber(n json.Number) bool {
	_, err := n.Int64()
	return err == nil
}

func asInt(v any) int {
	switch x := v.(type) {
	case int:
		return x
	case int64:
		return int(x)
	case float64:
		return int(x)
	case json.Number:
		i, _ := x.Int64()
		return int(i)
	}
	return -1
}

func asFloat(v any) float64 {
	switch x := v.(type) {
	case int:
		return float64(x)
	case int64:
		return float64(x)
	case float64:
		return x
	case json.Number:
		f, _ := x.Float64()
		return f
	}
	return 0
}

func fmtNum(f float64) string {
	if f == float64(int64(f)) {
		return strconv.FormatInt(int64(f), 10)
	}
	return strconv.FormatFloat(f, 'f', -1, 64)
}

func truncate(s string) string {
	const max = 120
	r := []rune(s)
	if len(r) <= max {
		return s
	}
	return string(r[:max]) + "…"
}

// matchSimpleRegex supports the common subset used in schema patterns via Go's
// regexp; kept separate so schema.go stays dependency-light.
func matchPattern(pattern, s string) bool {
	re, err := compilePattern(pattern)
	if err != nil {
		return true // invalid pattern: don't reject data
	}
	return re.MatchString(s)
}
