package ir

import "time"

// GoType describes the Go type a contract type expression resolves to.
type GoType struct {
	Kind string  // "string", "int64", "float64", "bool", "named", "slice"
	Elem *GoType // set when Kind == "slice"
	Name string  // set when Kind == "named": the Go type name to reference
}

func (t GoType) String() string {
	switch t.Kind {
	case "slice":
		return "[]" + t.Elem.String()
	case "named":
		return t.Name
	default:
		return t.Kind
	}
}

// Source is where a request field's value comes from.
type Source string

const (
	SourcePath   Source = "path"
	SourceQuery  Source = "query"
	SourceHeader Source = "header"
	SourceBody   Source = "json"
	SourceCtx    Source = "ctx"
	SourceTopic  Source = "topic"
)

// FieldIR is one field of a generated struct.
type FieldIR struct {
	GoName      string // Go field name, e.g. "NextCursor"
	Type        GoType
	Pointer     bool   // optional scalar fields are pointers; slices never are
	Optional    bool   // declared without "!"; unlike Pointer, also set for slices
	Source      Source // "" for a plain (non-request) struct field
	SourceName  string // original name for path/query/header/json; middleware name for ctx
	CtxKeyConst string // set only when Source == SourceCtx: the context key constant to read
}

// StructIR is one generated struct (named type, or auto-named request/response).
type StructIR struct {
	Name   string
	Fields []FieldIR
}

// MiddlewareIR is one declared middleware.
type MiddlewareIR struct {
	Name        string // contract name, e.g. "auth"
	GoField     string // Middlewares struct field, e.g. "Auth"
	Provides    string // Go type name it puts in context, "" if none
	CtxKeyConst string // generated context key constant name, "" if Provides == ""
}

// RouteIR is one resolved route, ready for codegen.
type RouteIR struct {
	Method       string
	Path         string // contract path, e.g. "/posts/{id}"
	MuxPattern   string // "METHOD /path", ready for http.ServeMux.Handle
	MethodName   string // Service interface method name
	Request      StructIR
	ResponseType string // Go type name used as `data`; "" means 204 No Content. For a Stream route, the event type.
	Stream       bool   // Server-Sent Events route: the service sends ResponseType values one by one
	Middlewares  []MiddlewareIR
}

// CronIR is one resolved cron job, ready for codegen.
type CronIR struct {
	Label      string        // job name as written, used in log messages
	MethodName string        // Service interface method name
	Every      time.Duration // already validated to be > 0
	EverySrc   string        // the raw contract expr, rendered as a comment
	OnStart    bool
}

// MQTTTopicIR is one resolved mqtt subscribe/publish entry.
type MQTTTopicIR struct {
	Topic      string   // contract topic, e.g. "devices/{id}/telemetry"
	Filter     string   // broker filter, each {param} level replaced by "+"
	MethodName string   // Service method (subscribe) or MQTT client method (publish, "Publish"+base)
	Message    StructIR // base+"Message": topic params (SourceTopic) then payload fields
	Params     []string // topic param names, in order
	QoS        byte
	Retain     bool
}

// ContractIR is the fully resolved contract, ready for codegen.
type ContractIR struct {
	ServiceName   string
	Middlewares   []MiddlewareIR
	Types         []StructIR // named types plus auto-named inline request/response types
	MQTTTypes     []StructIR // MQTT message structs: Go only, no TypeScript output
	Routes        []RouteIR
	Crons         []CronIR
	MQTTSubscribe []MQTTTopicIR
	MQTTPublish   []MQTTTopicIR
}
