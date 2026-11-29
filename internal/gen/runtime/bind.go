package runtime

import (
	"encoding/json"
	"io"
	"net/http"
	"reflect"
	"strconv"
	"strings"
)

// Bind decodes an HTTP request into dst, a pointer to a generated request
// struct. Fields are read by struct tag:
//
//   - `path:"name"`   — from r.PathValue(name)
//   - `query:"name"`  — from the URL query string
//   - `header:"Name"` — from the HTTP header
//   - `json:"name"`   — from the JSON body (decoded onto dst directly, so
//     non-body fields must carry `json:"-"` to stay out of it)
//
// A non-pointer, non-slice field is "required": if the value it resolves to
// is the zero value, binding fails with InvalidArgument and one entry per
// missing field in Details.
//
// ponytail: required-slice fields (`items: []string!`) can't be told apart
// from optional ones here, since both are plain non-pointer slices — a zero
// (nil) slice is never flagged. Add a `required:"true"` tag for slices if
// that gap matters.
func Bind(r *http.Request, dst any) error {
	if r.Body != nil {
		if err := json.NewDecoder(r.Body).Decode(dst); err != nil && err != io.EOF {
			return Errorf(InvalidArgument, "invalid JSON body: %v", err)
		}
	}

	v := reflect.ValueOf(dst).Elem()
	t := v.Type()
	missing := map[string]any{}

	for i := 0; i < t.NumField(); i++ {
		field := t.Field(i)
		fv := v.Field(i)

		switch {
		case field.Tag.Get("path") != "":
			name := field.Tag.Get("path")
			setStringField(fv, r.PathValue(name))
			if isRequired(fv) && fv.IsZero() {
				missing["path."+name] = "required"
			}
		case field.Tag.Get("query") != "":
			name := field.Tag.Get("query")
			if val := r.URL.Query().Get(name); val != "" {
				setStringField(fv, val)
			}
			if isRequired(fv) && fv.IsZero() {
				missing["query."+name] = "required"
			}
		case field.Tag.Get("header") != "":
			name := field.Tag.Get("header")
			if val := r.Header.Get(name); val != "" {
				setStringField(fv, val)
			}
			if isRequired(fv) && fv.IsZero() {
				missing["header."+name] = "required"
			}
		default:
			if jsonTag := field.Tag.Get("json"); jsonTag != "" && jsonTag != "-" {
				name := strings.Split(jsonTag, ",")[0]
				if isRequired(fv) && fv.IsZero() {
					missing["body."+name] = "required"
				}
			}
		}
	}

	if len(missing) > 0 {
		return Errorf(InvalidArgument, "missing required fields").WithDetails(missing)
	}
	return nil
}

// isRequired reports whether fv follows the "required" codegen convention:
// a plain (non-pointer) scalar field. Pointer fields are optional; slices
// are excluded (see the ponytail note on Bind).
func isRequired(fv reflect.Value) bool {
	return fv.Kind() != reflect.Ptr && fv.Kind() != reflect.Slice
}

// setStringField assigns the string value s (from a path/query/header) onto
// fv, which may be a pointer to or a plain string/int64/float64/bool. Values
// that fail to parse for numeric/bool fields are left unset — the zero-value
// required check above then reports it as missing.
func setStringField(fv reflect.Value, s string) {
	if s == "" {
		return
	}
	target := fv
	if fv.Kind() == reflect.Ptr {
		target = reflect.New(fv.Type().Elem()).Elem()
	}
	switch target.Kind() {
	case reflect.String:
		target.SetString(s)
	case reflect.Int64:
		if n, err := strconv.ParseInt(s, 10, 64); err == nil {
			target.SetInt(n)
		}
	case reflect.Float64:
		if n, err := strconv.ParseFloat(s, 64); err == nil {
			target.SetFloat(n)
		}
	case reflect.Bool:
		if b, err := strconv.ParseBool(s); err == nil {
			target.SetBool(b)
		}
	}
	if fv.Kind() == reflect.Ptr {
		fv.Set(target.Addr())
	}
}

// BindMessage decodes an MQTT message into dst, a pointer to a generated
// message struct: the JSON payload (empty = `{}`) fills the `json:"name"`
// fields and params fills the `topic:"name"` ones. Required fields follow the
// same convention as Bind and are reported as topic.<name> / body.<name>.
func BindMessage(params map[string]string, payload []byte, dst any) error {
	if len(payload) > 0 {
		if err := json.Unmarshal(payload, dst); err != nil {
			return Errorf(InvalidArgument, "invalid JSON payload: %v", err)
		}
	}

	v := reflect.ValueOf(dst).Elem()
	t := v.Type()
	missing := map[string]any{}
	for i := 0; i < t.NumField(); i++ {
		field, fv := t.Field(i), v.Field(i)
		key := ""
		if name := field.Tag.Get("topic"); name != "" {
			setStringField(fv, params[name])
			key = "topic." + name
		} else if jsonTag := field.Tag.Get("json"); jsonTag != "" && jsonTag != "-" {
			key = "body." + strings.Split(jsonTag, ",")[0]
		}
		if key != "" && isRequired(fv) && fv.IsZero() {
			missing[key] = "required"
		}
	}
	if len(missing) > 0 {
		return Errorf(InvalidArgument, "missing required fields").WithDetails(missing)
	}
	return nil
}

// topicParams reads each {name} level of pattern from topic, a concrete
// topic matched by pattern's filter. A level topic doesn't have is left out,
// so BindMessage reports it as a missing topic.<name>.
func topicParams(pattern, topic string) map[string]string {
	params := map[string]string{}
	levels := strings.Split(topic, "/")
	for i, l := range strings.Split(pattern, "/") {
		if strings.HasPrefix(l, "{") && i < len(levels) {
			params[l[1:len(l)-1]] = levels[i]
		}
	}
	return params
}

// buildTopic substitutes each {name} level of pattern with params[name]. A
// value that is empty or contains '/', '+' or '#' would change the topic's
// levels or turn it into a filter, so it is rejected with InvalidArgument.
func buildTopic(pattern string, params map[string]string) (string, error) {
	levels := strings.Split(pattern, "/")
	for i, l := range levels {
		if strings.HasPrefix(l, "{") {
			name := l[1 : len(l)-1]
			v := params[name]
			if v == "" || strings.ContainsAny(v, "/+#") {
				return "", Errorf(InvalidArgument, "invalid topic parameter %s: %q", name, v)
			}
			levels[i] = v
		}
	}
	return strings.Join(levels, "/"), nil
}
