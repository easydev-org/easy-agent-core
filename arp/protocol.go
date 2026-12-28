// Package arp is the Agent Resource Protocol (ARP v1) SDK for Go resource
// services. A resource service defines resource types and typed method
// handlers, and arp.Server handles NATS subjects, manifest publication,
// strict argument validation, idempotency, role checks and result/event
// envelopes. Resource services talk only to NATS and the public file API.
package arp

import (
	"encoding/json"
	"time"
)

const Version = "arp/1"

// Envelope is the common wire envelope for every ARP message.
type Envelope struct {
	Protocol  string          `json:"protocol"`
	Type      string          `json:"type"`
	MsgID     string          `json:"msg_id"`
	TS        string          `json:"ts"`
	ServiceID string          `json:"service_id,omitempty"`
	CallID    string          `json:"call_id,omitempty"`
	EventID   string          `json:"event_id,omitempty"`
	TraceID   string          `json:"trace_id,omitempty"`
	Caller    *Caller         `json:"caller,omitempty"`
	Payload   json.RawMessage `json:"payload,omitempty"`
	DedupKey  string          `json:"dedup_key,omitempty"`
}

// Caller carries no agent identity. The provider only ever sees the account id
// (in the invoke payload), the resource id whose role the account holds, and an
// opaque run id.
type Caller struct {
	RunID string `json:"run_id,omitempty"`
}

// Message types.
const (
	TypeManifest = "manifest"
	TypeInvoke   = "invoke"
	TypeCancel   = "cancel"
	TypeAck      = "ack"
	TypeProgress = "progress"
	TypeResult   = "result"
	TypeEvent    = "event"
)

// Manifest is the self-description a resource service publishes.
type Manifest struct {
	ServiceID        string         `json:"service_id"`
	InterfaceVersion string         `json:"interface_version"`
	Description      string         `json:"description,omitempty"`
	Descriptions     L10n           `json:"descriptions,omitempty"`
	ResourceTypes    []ResourceType `json:"resource_types"`
}

// ResourceType describes one resource type.
type ResourceType struct {
	Type         string          `json:"type"`
	Description  string          `json:"description,omitempty"`
	Descriptions L10n            `json:"descriptions,omitempty"`
	Stateful     bool            `json:"stateful,omitempty"`
	Roles        map[string]Role `json:"roles,omitempty"`
	Methods      []Method        `json:"methods"`
	Events       []EventDecl     `json:"events,omitempty"`
	UI           *UI             `json:"ui,omitempty"`
	// ParentType is the parent resource type for child resources (e.g.
	// github.branch has parent github.repo). Empty for top-level types.
	ParentType string `json:"parent_type,omitempty"`
}

// Role declares a resource-side role and its level (higher = more privileged).
type Role struct {
	Level        int    `json:"level"`
	Description  string `json:"description,omitempty"`
	Descriptions L10n   `json:"descriptions,omitempty"`
}

// UI declares the optional UI bundle/cards for a resource type or method.
// The console renders it in an iframe;
// card = template for one call result, detail = panel for a resource instance.
type UI struct {
	Base    string `json:"base,omitempty"`    // base URL of the UI bundle (fixed version)
	Version string `json:"version,omitempty"` // bundle version (pinned)
	SHA256  string `json:"sha256,omitempty"`  // optional integrity digest
	Card    string `json:"card,omitempty"`    // card template id for a method result
	Detail  string `json:"detail,omitempty"`  // panel template id for a resource instance
	Icon    string `json:"icon,omitempty"`
	Height  int    `json:"height,omitempty"` // suggested initial card height in px
}

// Method declares a callable method.
type Method struct {
	MethodID      string         `json:"method_id"`
	Description   string         `json:"description,omitempty"`
	Descriptions  L10n           `json:"descriptions,omitempty"`
	ParamsSchema  map[string]any `json:"params_schema"`
	ResultSchema  map[string]any `json:"result_schema,omitempty"`
	Effect        string         `json:"effect,omitempty"` // read|write|dangerous
	Idempotent    bool           `json:"idempotent,omitempty"`
	Async         bool           `json:"async,omitempty"`
	TimeoutMS     int            `json:"timeout_ms,omitempty"`
	RequiredScope string         `json:"required_scope,omitempty"`
	RequiredRole  string         `json:"required_role,omitempty"`
	Deprecated    bool           `json:"deprecated,omitempty"`
	ReplacedBy    string         `json:"replaced_by,omitempty"`
	UI            *UI            `json:"ui,omitempty"`
}

// WithUI sets the resource-type level UI (bundle base/detail panel).
func (s *Service) WithUI(rtType string, ui UI) *Service {
	if rt := s.findRT(rtType); rt != nil {
		rt.UI = &ui
	}
	return s
}

// EventDecl declares an event type the service may emit.
type EventDecl struct {
	EventType     string         `json:"event_type"`
	Description   string         `json:"description,omitempty"`
	Descriptions  L10n           `json:"descriptions,omitempty"`
	PayloadSchema map[string]any `json:"payload_schema,omitempty"`
}

// InvokePayload is the payload of an invoke envelope.
type InvokePayload struct {
	ResourceType string `json:"resource_type"`
	ResourceID   string `json:"resource_id"`
	Method       string `json:"method"`
	// AccountID is the provider-side account holding ResourceID. Core binds each
	// (agent_id, service_id) to exactly one account and injects its id into
	// EVERY invoke payload automatically (like Lang); the provider looks up the
	// account's resource list to judge resource-level permission. It is never an
	// agent argument and never an agent identity.
	AccountID string `json:"account_id,omitempty"`
	// Lang is the agent's working language (zh/en). Core injects it into EVERY
	// invoke payload automatically when publishing to NATS (it is never an agent
	// tool argument and never stored on a session/resource context); resource
	// handlers read it per call as ctx.Language / ctx.T(...).
	Lang           string          `json:"lang,omitempty"`
	Args           json.RawMessage `json:"args"`
	IdempotencyKey string          `json:"idempotency_key,omitempty"`
	DeadlineMS     int             `json:"deadline_ms,omitempty"`
	DeadlineAt     string          `json:"deadline_at,omitempty"`
	Attempt        int             `json:"attempt,omitempty"`
}

// AckPayload is the payload of an ack envelope.
type AckPayload struct {
	Accepted  bool   `json:"accepted"`
	Duplicate bool   `json:"duplicate,omitempty"`
	Error     *Error `json:"error,omitempty"`
}

// ProgressPayload is the payload of a progress envelope.
type ProgressPayload struct {
	Percent int            `json:"percent,omitempty"`
	Message string         `json:"message,omitempty"`
	Extra   map[string]any `json:"extra,omitempty"`
}

// ResultPayload is the payload of a result envelope.
type ResultPayload struct {
	OK         bool            `json:"ok"`
	Result     json.RawMessage `json:"result,omitempty"`
	Error      *Error          `json:"error,omitempty"`
	Role       string          `json:"role,omitempty"`
	DurationMS int64           `json:"duration_ms,omitempty"`
}

// CancelPayload is the payload of a cancel envelope.
type CancelPayload struct {
	Reason string `json:"reason,omitempty"`
}

// EventPayload is the payload of an event envelope. Events carry the account
// id(s) holding the resource; core maps account_id → agent_id and delivers to
// the bound agents' inboxes. TargetAgents is deprecated and ignored by core.
type EventPayload struct {
	ResourceType string          `json:"resource_type"`
	ResourceID   string          `json:"resource_id"`
	EventType    string          `json:"event_type"`
	AccountID    string          `json:"account_id,omitempty"`
	AccountIDs   []string        `json:"account_ids,omitempty"`
	TargetAgents []string        `json:"target_agents,omitempty"`
	Payload      json.RawMessage `json:"payload,omitempty"`
	DedupKey     string          `json:"dedup_key,omitempty"`
}

// Error is the unified ARP error structure.
type Error struct {
	Code      string         `json:"code"`
	Message   string         `json:"message"`
	Details   map[string]any `json:"details,omitempty"`
	Retryable bool           `json:"retryable,omitempty"`
}

func (e *Error) Error() string {
	if e == nil {
		return ""
	}
	return e.Code + ": " + e.Message
}

// Error codes.
const (
	ErrForbidden   = "forbidden"
	ErrWithdrawn   = "withdrawn"
	ErrNotFound    = "not_found"
	ErrInvalidArgs = "invalid_args"
	ErrAPIChanged  = "api_changed"
	ErrConflict    = "conflict"
	ErrRateLimited = "rate_limited"
	ErrUnavailable = "unavailable"
	ErrTimeout     = "timeout"
	ErrCancelled   = "cancelled"
	ErrInternal    = "internal"
	ErrUnsupported = "unsupported"
)

// Violation is one argument validation failure.
type Violation struct {
	Path     string `json:"path"`
	Expected string `json:"expected"`
	Actual   string `json:"actual"`
	Value    string `json:"value,omitempty"`
	Message  string `json:"message"`
}

// InvalidArgs builds the standard invalid_args error from violations.
func InvalidArgs(op string, vs []Violation) *Error {
	msg := "invalid arguments for " + op
	if len(vs) > 0 {
		msg += ": " + itoa(len(vs)) + " violation(s)"
	}
	return &Error{Code: ErrInvalidArgs, Message: msg, Details: map[string]any{"violations": vs}}
}

// NewError builds an error with a code and message.
func NewError(code, msg string, details map[string]any) *Error {
	return &Error{Code: code, Message: msg, Details: details}
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}

// nowRFC3339 is the timestamp format on envelopes.
func nowRFC3339() string { return time.Now().UTC().Format(time.RFC3339Nano) }
