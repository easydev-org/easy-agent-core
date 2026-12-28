package arp

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// Service is the resource service definition builder.
type Service struct {
	ServiceID        string
	InterfaceVersion string
	Description      string
	Descriptions     L10n
	resourceTypes    []*ResourceType
	methods          map[string]map[string]*methodDef // resourceType -> method_id -> def
	roles            map[string]map[string]Role       // resourceType -> role -> Role
	provisions       map[string]func(*Ctx, ProvisionArgs) (ProvisionResult, *Error)
	deprovisions     map[string]func(*Ctx, ProvisionArgs) *Error
	messages         map[string]L10n // i18n catalog for handlers (ctx.T)
}

type methodDef struct {
	decl     Method
	argType  string // go type name for error messages
	validate func(json.RawMessage) []Violation
	handler  func(ctx *Ctx, args json.RawMessage) (any, *Error)
}

// Ctx is passed to method handlers.
type Ctx struct {
	Caller    Caller
	ServiceID string
	CallID    string
	Resource  string
	Method    string
	Role      string
	// AccountID is the provider-side account that holds Resource (injected by
	// core into the invoke payload). Empty in legacy/no-account paths.
	AccountID string
	// Language is this call's lang (zh/en), read from the invoke payload's
	// per-call `lang` field (core adds it to every invoke automatically). It is
	// not persisted anywhere; handlers use ctx.T(key, args...) through the SDK
	// i18n catalog.
	Language string
	// Cancel is cancelled when core sends cancel or the deadline passes.
	Cancel context.Context

	catalog map[string]L10n // service-level message catalog (nil → English fallback)
}

// T returns the message for key localized to the invoke's Language, formatted
// with args (fmt.Sprintf). The catalog is registered with Service.Messages;
// when the key or the language is missing, fall back to the English entry or
// the key itself.
func (c *Ctx) T(key string, args ...any) string {
	if c == nil {
		return key
	}
	text := ""
	if c.catalog != nil {
		if m, ok := c.catalog[key]; ok {
			text = m.Pick(c.Language)
		}
	}
	if text == "" {
		text = key
	}
	if len(args) > 0 {
		return fmt.Sprintf(text, args...)
	}
	return text
}

// NewLocalizedError builds an ARP error whose message is localized through
// ctx.T (key in the service catalog).
func (c *Ctx) NewLocalizedError(code, key string, details map[string]any, args ...any) *Error {
	return NewError(code, c.T(key, args...), details)
}

// Messages registers the service's i18n message catalog: key -> {lang: text}.
// Resource handlers call ctx.T(key, args...) to get text in the caller's
// language (zh/en). The catalog is optional; keys without an entry return as-is.
func (s *Service) Messages(catalog map[string]L10n) *Service {
	s.messages = catalog
	return s
}

// Handler is a typed method handler.
type Handler[T any] func(ctx *Ctx, args T) (any, *Error)

// New creates a resource service builder.
func New(serviceID, interfaceVersion string) *Service {
	return &Service{
		ServiceID:        serviceID,
		InterfaceVersion: interfaceVersion,
		methods:          map[string]map[string]*methodDef{},
		roles:            map[string]map[string]Role{},
	}
}

// Resource adds a resource type.
func (s *Service) Resource(rt ResourceType) *Service {
	if rt.Methods == nil {
		rt.Methods = nil
	}
	if s.roles[rt.Type] == nil && rt.Roles != nil {
		s.roles[rt.Type] = rt.Roles
	}
	if s.methods[rt.Type] == nil {
		s.methods[rt.Type] = map[string]*methodDef{}
	}
	rt.Methods = nil // methods are added via Method()
	s.resourceTypes = append(s.resourceTypes, &rt)
	return s
}

func (s *Service) findRT(rtType string) *ResourceType {
	for _, rt := range s.resourceTypes {
		if rt.Type == rtType {
			return rt
		}
	}
	return nil
}

// Roles declares the role levels for a resource type (higher = more privileged).
func (s *Service) Roles(rtType string, roles map[string]Role) *Service {
	s.roles[rtType] = roles
	if rt := s.findRT(rtType); rt != nil {
		rt.Roles = roles
	}
	return s
}

// Method adds a strongly-typed method to a resource type. The params schema is
// generated from T's struct tags and used both in the manifest and for strict
// argument validation before the handler runs.
func TypedMethod[T any](s *Service, rtType string, decl Method, h Handler[T]) *Service {
	rt := s.findRT(rtType)
	if rt == nil {
		panic("arp: Method on unknown resource type " + rtType)
	}
	schema := SchemaFromType(reflectType[T]())
	decl.ParamsSchema = schema
	if decl.Effect == "" {
		decl.Effect = "read"
	}
	rt.Methods = append(rt.Methods, decl)
	s.methods[rtType][decl.MethodID] = &methodDef{
		decl:    decl,
		argType: typeName[T](),
		validate: func(raw json.RawMessage) []Violation {
			return ValidateSchema(schema, raw)
		},
		handler: func(ctx *Ctx, raw json.RawMessage) (any, *Error) {
			var t T
			dec := json.NewDecoder(strings.NewReader(string(raw)))
			dec.UseNumber()
			if err := dec.Decode(&t); err != nil {
				return nil, InvalidArgs(rtType+"."+decl.MethodID, []Violation{{Path: "", Expected: "valid arguments", Actual: "invalid JSON", Message: err.Error()}})
			}
			return h(ctx, t)
		},
	}
	return s
}

// MethodFunc is the untyped escape hatch (schema must be provided in decl).
func (s *Service) MethodFunc(rtType string, decl Method, h func(ctx *Ctx, args json.RawMessage) (any, *Error)) *Service {
	rt := s.findRT(rtType)
	if rt == nil {
		panic("arp: MethodFunc on unknown resource type " + rtType)
	}
	if decl.ParamsSchema == nil {
		decl.ParamsSchema = map[string]any{"type": "object", "additionalProperties": true}
	}
	if decl.Effect == "" {
		decl.Effect = "read"
	}
	rt.Methods = append(rt.Methods, decl)
	s.methods[rtType][decl.MethodID] = &methodDef{
		decl: decl,
		validate: func(raw json.RawMessage) []Violation {
			return ValidateSchema(decl.ParamsSchema, raw)
		},
		handler: h,
	}
	return s
}

// Event declares an event type on a resource type.
func (s *Service) Event(rtType string, ev EventDecl) *Service {
	if rt := s.findRT(rtType); rt != nil {
		rt.Events = append(rt.Events, ev)
	}
	return s
}

// Manifest builds the current manifest.
func (s *Service) Manifest() Manifest {
	rts := make([]ResourceType, 0, len(s.resourceTypes))
	for _, r := range s.resourceTypes {
		cp := *r
		cp.Methods = append([]Method(nil), r.Methods...)
		if roles, ok := s.roles[r.Type]; ok {
			cp.Roles = roles
		}
		rts = append(rts, cp)
	}
	return Manifest{ServiceID: s.ServiceID, InterfaceVersion: s.InterfaceVersion, Description: s.Description, Descriptions: s.Descriptions, ResourceTypes: rts}
}

// RoleStore is the legacy resource_id → role map (deprecated: superseded by
// AccountStore, which keys roles by (account_id, resource_type, resource_id)).
// It is kept so existing services/tests compile during migration; role
// resolution prefers the account store and falls back to the RoleStore only
// when no account id is present on the invoke.
type RoleStore interface {
	Get(resourceType, resourceID string) string
	Set(resourceType, resourceID, role string)
	Delete(resourceType, resourceID string)
}

// MemoryRoleStore is the default in-memory RoleStore.
type MemoryRoleStore struct {
	mu   sync.RWMutex
	role map[string]string
}

func NewMemoryRoleStore() *MemoryRoleStore { return &MemoryRoleStore{role: map[string]string{}} }

func (m *MemoryRoleStore) key(rt, rid string) string { return rt + "\x00" + rid }

func (m *MemoryRoleStore) Get(rt, rid string) string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.role[m.key(rt, rid)]
}

func (m *MemoryRoleStore) Set(rt, rid, role string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if role == "" {
		delete(m.role, m.key(rt, rid))
		return
	}
	m.role[m.key(rt, rid)] = role
}

func (m *MemoryRoleStore) Delete(rt, rid string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.role, m.key(rt, rid))
}

// Options configure a running service.
type Options struct {
	NATSURL      string
	FilesURL     string       // public file service base URL (for FileClient)
	AccountStore AccountStore // accounts + their resources/roles (source of truth)
	RoleStore    RoleStore    // deprecated: resource_id → role fallback when no account id
	Idempotency  IdempotencyStore
	MaxPayload   int
	Concurrency  int
	Log          *slog.Logger
	AutoAck      bool       // send ack(accepted) before running every handler
	NATSConn     *nats.Conn // reuse an existing (embedded) connection
}

// IdempotencyStore remembers finished results per idempotency_key.
type IdempotencyStore interface {
	Get(key string) (json.RawMessage, bool)
	Put(key string, result json.RawMessage)
}

type memIdempotency struct {
	mu    sync.Mutex
	items map[string]json.RawMessage
	max   int
	order []string
}

func NewMemoryIdempotency(max int) IdempotencyStore {
	if max <= 0 {
		max = 10000
	}
	return &memIdempotency{items: map[string]json.RawMessage{}, max: max}
}

func (m *memIdempotency) Get(key string) (json.RawMessage, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.items[key]
	return v, ok
}

func (m *memIdempotency) Put(key string, result json.RawMessage) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.items[key]; !exists {
		m.order = append(m.order, key)
	}
	m.items[key] = result
	for len(m.order) > m.max {
		old := m.order[0]
		m.order = m.order[1:]
		delete(m.items, old)
	}
}

// Server is the running ARP service: connects to NATS, publishes the manifest,
// consumes invoke/cancel and emits ack/progress/result/event.
type Server struct {
	svc   *Service
	opt   Options
	nc    *nats.Conn
	js    jetstream.JetStream
	ownNC bool
	log   *slog.Logger

	mu      sync.Mutex
	cancels map[string]context.CancelFunc
	wg      sync.WaitGroup

	// local mode (tests / rsdktest): no NATS; outputs go to localOut.
	local    bool
	localOut func(kind string, env Envelope, payload any)
}

// NewServer prepares a server (does not connect yet).
func NewServer(svc *Service, opt Options) *Server {
	if opt.Log == nil {
		opt.Log = slog.Default()
	}
	if opt.Idempotency == nil {
		opt.Idempotency = NewMemoryIdempotency(0)
	}
	if opt.AccountStore == nil {
		opt.AccountStore = NewMemoryAccountStore()
	}
	if opt.RoleStore == nil {
		opt.RoleStore = NewMemoryRoleStore()
	}
	if opt.Concurrency <= 0 {
		opt.Concurrency = 16
	}
	return &Server{svc: svc, opt: opt, log: opt.Log, cancels: map[string]context.CancelFunc{}}
}

// Run connects to NATS, publishes the manifest and serves until ctx is done.
func (s *Server) Run(ctx context.Context) error {
	nc := s.opt.NATSConn
	if nc == nil {
		url := s.opt.NATSURL
		if url == "" {
			url = nats.DefaultURL
		}
		var err error
		nc, err = nats.Connect(url, nats.Name("arp:"+s.svc.ServiceID))
		if err != nil {
			return fmt.Errorf("arp: nats connect: %w", err)
		}
		s.ownNC = true
	}
	s.nc = nc
	js, err := jetstream.New(nc)
	if err != nil {
		return fmt.Errorf("arp: jetstream: %w", err)
	}
	s.js = js

	// Ensure streams exist (idempotent; core normally creates them first).
	if _, err := js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name: "RES_INVOKE", Subjects: []string{"agent.res.*.invoke", "agent.res.*.cancel"},
		Storage: jetstream.FileStorage, MaxAge: time.Hour,
	}); err != nil {
		return fmt.Errorf("arp: stream RES_INVOKE: %w", err)
	}
	if _, err := js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name: "RES_RESULT", Subjects: []string{"agent.res.*.ack", "agent.res.*.progress", "agent.res.*.result"},
		Storage: jetstream.FileStorage, MaxAge: 24 * time.Hour,
	}); err != nil {
		return fmt.Errorf("arp: stream RES_RESULT: %w", err)
	}
	if _, err := js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name: "RES_MANIFEST", Subjects: []string{"agent.res.*.manifest"},
		Storage: jetstream.FileStorage, MaxAge: 30 * 24 * time.Hour,
	}); err != nil {
		return fmt.Errorf("arp: stream RES_MANIFEST: %w", err)
	}
	if _, err := js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name: "RES_EVENT", Subjects: []string{"agent.res.*.event"},
		Storage: jetstream.FileStorage, MaxAge: 24 * time.Hour,
	}); err != nil {
		return fmt.Errorf("arp: stream RES_EVENT: %w", err)
	}

	if err := s.PublishManifest(ctx); err != nil {
		return err
	}

	// Durable consumer for invoke (shared by all replicas of this service).
	cons, err := js.CreateOrUpdateConsumer(ctx, "RES_INVOKE", jetstream.ConsumerConfig{
		Durable:       "svc_" + sanitize(s.svc.ServiceID),
		FilterSubject: "agent.res." + s.svc.ServiceID + ".invoke",
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       2 * time.Minute,
		MaxDeliver:    -1,
	})
	if err != nil {
		return fmt.Errorf("arp: invoke consumer: %w", err)
	}
	cc, err := cons.Consume(func(m jetstream.Msg) {
		s.handleInvokeMsg(m)
	})
	if err != nil {
		return fmt.Errorf("arp: consume: %w", err)
	}
	defer cc.Stop()

	// Ensure provision streams exist (idempotent).
	if _, err := js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name: "RES_PROVISION", Subjects: []string{"agent.res.*.provision", "agent.res.*.deprovision"},
		Storage: jetstream.FileStorage, MaxAge: 24 * time.Hour,
	}); err != nil {
		return fmt.Errorf("arp: stream RES_PROVISION: %w", err)
	}
	if _, err := js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name: "RES_PROVISION_RESULT", Subjects: []string{"agent.res.*.provision_result"},
		Storage: jetstream.FileStorage, MaxAge: 24 * time.Hour,
	}); err != nil {
		return fmt.Errorf("arp: stream RES_PROVISION_RESULT: %w", err)
	}
	// Always consume provision/deprovision: the SDK remembers resource_id → role
	// from provision messages even when the service registers no provision handler.
	pcons, err := js.CreateOrUpdateConsumer(ctx, "RES_PROVISION", jetstream.ConsumerConfig{
		Durable:       "provision_" + sanitize(s.svc.ServiceID),
		FilterSubject: "agent.res." + s.svc.ServiceID + ".provision",
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       2 * time.Minute,
		MaxDeliver:    -1,
	})
	if err != nil {
		return fmt.Errorf("arp: provision consumer: %w", err)
	}
	pcc, err := pcons.Consume(func(m jetstream.Msg) {
		s.handleProvisionMsg(m)
	})
	if err != nil {
		return fmt.Errorf("arp: provision consume: %w", err)
	}
	defer pcc.Stop()
	dcons, derr := js.CreateOrUpdateConsumer(ctx, "RES_PROVISION", jetstream.ConsumerConfig{
		Durable:       "deprovision_" + sanitize(s.svc.ServiceID),
		FilterSubject: "agent.res." + s.svc.ServiceID + ".deprovision",
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       2 * time.Minute,
		MaxDeliver:    -1,
	})
	if derr == nil {
		if dcc, cerr := dcons.Consume(func(m jetstream.Msg) { s.handleDeprovisionMsg(m) }); cerr == nil {
			defer dcc.Stop()
		}
	}

	// Cancel subscription (core NATS; best-effort).
	_, _ = nc.Subscribe("agent.res."+s.svc.ServiceID+".cancel", func(m *nats.Msg) {
		s.handleCancel(m.Data)
	})
	_ = nc.Flush()

	s.log.Info("arp service running", "service", s.svc.ServiceID, "version", s.svc.InterfaceVersion, "resources", len(s.svc.resourceTypes))
	<-ctx.Done()
	s.wg.Wait()
	if s.ownNC {
		_ = nc.Drain()
	}
	return nil
}

// PublishManifest publishes the current manifest to agent.res.<sid>.manifest.
func (s *Server) PublishManifest(ctx context.Context) error {
	pay, _ := json.Marshal(s.svc.Manifest())
	// No Nats-Msg-Id dedup on manifests: a restarted service must always
	// re-publish its current manifest (same interface_version may carry new
	// descriptions/schema fixes), and core upserts by service_id.
	env := Envelope{Protocol: Version, Type: TypeManifest, MsgID: newID(), TS: nowRFC3339(), ServiceID: s.svc.ServiceID, Payload: pay}
	b, _ := json.Marshal(env)
	_, err := s.js.PublishMsg(ctx, &nats.Msg{Subject: "agent.res." + s.svc.ServiceID + ".manifest", Data: b})
	return err
}

func (s *Server) handleInvokeMsg(m jetstream.Msg) {
	var env Envelope
	if err := json.Unmarshal(m.Data(), &env); err != nil || env.Type != TypeInvoke {
		_ = m.Ack()
		return
	}
	var p InvokePayload
	if err := json.Unmarshal(env.Payload, &p); err != nil {
		_ = m.Ack()
		_ = s.sendResult(env, ResultPayload{OK: false, Error: InvalidArgs("invoke", []Violation{{Path: "payload", Expected: "invoke payload", Actual: "invalid", Message: err.Error()}})})
		return
	}
	// Ack the NATS delivery quickly; the handler runs asynchronously.
	_ = m.Ack()
	// JetStream redelivery may repeat the same call; dedup by call_id + attempt.
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		s.execute(env, p)
	}()
}

func (s *Server) execute(env Envelope, p InvokePayload) {
	start := time.Now()
	op := p.ResourceType + "." + p.Method
	send := func(rp ResultPayload) {
		rp.DurationMS = time.Since(start).Milliseconds()
		_ = s.sendResult(env, rp)
	}
	rt := s.svc.findRT(p.ResourceType)
	if rt == nil {
		send(ResultPayload{OK: false, Error: NewError(ErrAPIChanged, "unknown resource type "+p.ResourceType, map[string]any{"known_types": s.svc.typeNames()})})
		return
	}
	defs := s.svc.methods[p.ResourceType]
	if defs == nil {
		send(ResultPayload{OK: false, Error: NewError(ErrAPIChanged, "no methods for resource type "+p.ResourceType, nil)})
		return
	}
	def, ok := defs[p.Method]
	if !ok {
		send(ResultPayload{OK: false, Error: NewError(ErrAPIChanged, "unknown method "+op, map[string]any{"known_methods": s.svc.methodNames(p.ResourceType)})})
		return
	}

	// 1. idempotency: a finished call with the same key returns the stored result.
	idemKey := p.IdempotencyKey
	if idemKey == "" {
		idemKey = env.CallID
	}
	accountID := p.AccountID
	if idemKey != "" {
		if raw, ok := s.opt.Idempotency.Get(idemKey); ok {
			var rp ResultPayload
			if json.Unmarshal(raw, &rp) == nil {
				rp.Role = s.roleFor(accountID, p)
				_ = s.sendAck(env, AckPayload{Accepted: true, Duplicate: true})
				send(rp)
				return
			}
		}
	}

	// 2. strict argument validation (before role check? args are cheaper and
	//    reveal no privilege info; but role check first prevents probing).
	role := s.roleFor(accountID, p)
	if def.decl.RequiredRole != "" {
		roles := s.svc.roles[p.ResourceType]
		req, okReq := roles[def.decl.RequiredRole]
		got, okGot := roles[role]
		if role == "" || !okGot || (okReq && got.Level < req.Level) {
			send(ResultPayload{OK: false, Role: role, Error: forbiddenByResource(p, accountID, def.decl.RequiredRole, role)})
			return
		}
	}

	violations := def.validate(p.Args)
	if len(violations) > 0 {
		send(ResultPayload{OK: false, Role: role, Error: InvalidArgs(op, violations)})
		return
	}

	// Always acknowledge after argument validation and role check: the ack
	// ("accepted, processing") is the synchronous verdict the caller's invoke
	// tool receives; the real result follows later as a separate message.
	_ = s.sendAck(env, AckPayload{Accepted: true})

	// 3. build handler context with timeout/cancel.
	cctx := context.Background()
	var cancel context.CancelFunc
	if p.DeadlineMS > 0 {
		cctx, cancel = context.WithTimeout(cctx, time.Duration(p.DeadlineMS)*time.Millisecond)
	} else {
		cctx, cancel = context.WithCancel(cctx)
	}
	defer cancel()
	s.mu.Lock()
	s.cancels[env.CallID] = cancel
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.cancels, env.CallID)
		s.mu.Unlock()
	}()

	hctx := &Ctx{Caller: *env.Caller, ServiceID: s.svc.ServiceID, CallID: env.CallID,
		Resource: p.ResourceID, Method: p.Method, Role: role, AccountID: accountID, Language: normalizeLang(p.Lang), Cancel: cctx, catalog: s.svc.messages}

	// Run handler with panic recovery.
	var result any
	var aerr *Error
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer func() {
			if r := recover(); r != nil {
				aerr = NewError(ErrInternal, fmt.Sprintf("handler panic: %v", r), nil)
			}
		}()
		result, aerr = def.handler(hctx, p.Args)
	}()
	select {
	case <-done:
	case <-cctx.Done():
		if errors.Is(cctx.Err(), context.DeadlineExceeded) {
			aerr = NewError(ErrTimeout, "handler exceeded deadline", map[string]any{"deadline_ms": p.DeadlineMS})
		} else {
			aerr = NewError(ErrCancelled, "handler cancelled", nil)
		}
	}

	var rp ResultPayload
	if aerr != nil {
		rp = ResultPayload{OK: false, Role: role, Error: aerr}
	} else {
		raw, err := json.Marshal(result)
		if err != nil {
			rp = ResultPayload{OK: false, Role: role, Error: NewError(ErrInternal, "marshal result: "+err.Error(), nil)}
		} else {
			rp = ResultPayload{OK: true, Role: role, Result: raw}
		}
	}
	// Store idempotent result (without duration so repeated calls look the same).
	stored, _ := json.Marshal(ResultPayload{OK: rp.OK, Result: rp.Result, Error: rp.Error, Role: rp.Role})
	if idemKey != "" && (rp.OK || (rp.Error != nil && rp.Error.Code != ErrInvalidArgs && rp.Error.Code != ErrForbidden)) {
		s.opt.Idempotency.Put(idemKey, stored)
	}
	send(rp)
}

// roleFor resolves the caller's role for the target resource. With an account
// id (the normal path) the account's resource list is the source of truth; an
// account that does not hold this resource has no role. Without an account id
// (legacy path) it falls back to the deprecated resource_id → role store.
func (s *Server) roleFor(accountID string, p InvokePayload) string {
	if accountID != "" {
		if s.opt.AccountStore == nil {
			return ""
		}
		b, ok := s.opt.AccountStore.FindResource(accountID, p.ResourceType, p.ResourceID)
		if !ok || b.Expired() {
			return ""
		}
		return b.Role
	}
	if s.opt.RoleStore == nil {
		return ""
	}
	return s.opt.RoleStore.Get(p.ResourceType, p.ResourceID)
}

func forbiddenByResource(p InvokePayload, accountID, requiredRole, actualRole string) *Error {
	msg := fmt.Sprintf("role %q cannot call %s.%s: requires role %q", actualRole, p.ResourceType, p.Method, requiredRole)
	if accountID != "" && actualRole == "" {
		msg = fmt.Sprintf("account %q has no access to %s/%s (requires role %q)", accountID, p.ResourceType, p.ResourceID, requiredRole)
	}
	return &Error{Code: ErrForbidden, Message: msg,
		Details: map[string]any{"denied_by": "resource", "required_role": requiredRole, "actual_role": actualRole,
			"resource_type": p.ResourceType, "resource_id": p.ResourceID, "method": p.Method}}
}

// ProvisionArgs is passed to a provision/deprovision handler.
//
// Semantics under the account model:
//   - Provision: add resource (resource_type, resource_id) with role/scope/ttl
//     to account_id. When account_id is empty the provider creates a new
//     account and returns its generated id in ProvisionResult.AccountID; when
//     non-empty it ensures that account exists and adds the resource to it.
//   - Deprovision: remove resource (resource_type, resource_id) from
//     account_id (the account itself is kept).
//
// The provider never sees agent_id: core resolves (agent, service) → account
// itself and registers/updates accounts via this protocol.
type ProvisionArgs struct {
	RequestID    string `json:"request_id,omitempty"`
	AccountID    string `json:"account_id,omitempty"`
	ResourceType string `json:"resource_type"`
	ResourceID   string `json:"resource_id"`
	Role         string `json:"role,omitempty"`
	Scope        string `json:"scope,omitempty"`
	TTLSeconds   int    `json:"ttl_seconds,omitempty"`
	DecidedBy    string `json:"decided_by,omitempty"`
}

// ProvisionResult is returned by a provision handler. OK=false with Error set
// means the resource could not be added; AccountID is the account the
// resource now belongs to (generated by the provider when the request left it
// empty).
type ProvisionResult struct {
	OK           bool           `json:"ok"`
	RequestID    string         `json:"request_id,omitempty"`
	AccountID    string         `json:"account_id,omitempty"`
	ResourceType string         `json:"resource_type"`
	ResourceID   string         `json:"resource_id"`
	Details      map[string]any `json:"details,omitempty"`
	Error        *Error         `json:"error,omitempty"`
}

// Provision registers a provisioning handler for a resource type. The SDK
// consumes agent.res.<sid>.provision and replies on .provision_result.
func Provision(svc *Service, rtType string, h func(ctx *Ctx, a ProvisionArgs) (ProvisionResult, *Error)) *Service {
	if svc.provisions == nil {
		svc.provisions = map[string]func(*Ctx, ProvisionArgs) (ProvisionResult, *Error){}
	}
	svc.provisions[rtType] = h
	return svc
}

// Deprovision registers a cleanup handler for a resource type.
func Deprovision(svc *Service, rtType string, h func(ctx *Ctx, a ProvisionArgs) *Error) *Service {
	if svc.deprovisions == nil {
		svc.deprovisions = map[string]func(*Ctx, ProvisionArgs) *Error{}
	}
	svc.deprovisions[rtType] = h
	return svc
}

// accountResolver is implemented by provision handlers that want to decide
// which account receives the resource (e.g. lookup an existing account by
// resource id); the generic flow is: use a.AccountID (creating it if absent),
// or create a fresh account id when a.AccountID is empty.
func (s *Server) ensureAccount(accountID, resourceType, resourceID string, role, scope string, ttl int) (string, error) {
	if s.opt.AccountStore == nil {
		return "", NewError(ErrUnsupported, "service has no account store", nil)
	}
	if accountID == "" {
		accountID = newID()
	}
	s.opt.AccountStore.PutAccount(accountID)
	if resourceID != "" {
		b := ResourceBinding{ResourceType: resourceType, ResourceID: resourceID, Role: role, Scope: scope}
		if ttl > 0 {
			exp := time.Now().Add(time.Duration(ttl) * time.Second)
			b.ExpiresAt = &exp
		}
		if err := s.opt.AccountStore.PutResource(accountID, b); err != nil {
			return accountID, err
		}
	}
	return accountID, nil
}

func (s *Server) handleProvisionMsg(m jetstream.Msg) {
	var env Envelope
	if json.Unmarshal(m.Data(), &env) != nil || env.Type != "provision" {
		_ = m.Ack()
		return
	}
	_ = m.Ack()
	var a ProvisionArgs
	if json.Unmarshal(env.Payload, &a) != nil {
		return
	}
	// Determine the account before running the handler: empty account_id means
	// "register a new account" (the id is generated here; the handler may
	// return a different existing account id to reuse it).
	aid := a.AccountID
	if aid == "" {
		aid = newID()
	}
	a.AccountID = aid
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		res := ProvisionResult{OK: true, RequestID: a.RequestID, AccountID: aid, ResourceType: a.ResourceType, ResourceID: a.ResourceID}
		if h := s.svc.provisions[a.ResourceType]; h != nil {
			out, aerr := h(&Ctx{Caller: Caller{}, ServiceID: s.svc.ServiceID, Resource: a.ResourceID, Method: "provision", AccountID: aid}, a)
			if aerr != nil {
				res.OK = false
				res.Error = aerr
				_ = s.publishProvisionResult(env, res)
				return
			}
			res = out
			res.RequestID, res.ResourceType, res.ResourceID = a.RequestID, a.ResourceType, a.ResourceID
			if res.AccountID == "" {
				res.AccountID = aid
			}
			if res.Error != nil || !res.OK {
				res.OK = false
				if res.Error == nil {
					res.Error = NewError(ErrInternal, "provision handler rejected the request", nil)
				}
				_ = s.publishProvisionResult(env, res)
				return
			}
		}
		// Record the resource on the account (creating the account if needed).
		if _, err := s.ensureAccount(res.AccountID, a.ResourceType, a.ResourceID, a.Role, a.Scope, a.TTLSeconds); err != nil {
			res.OK = false
			res.Error = NewError(ErrInternal, err.Error(), nil)
		}
		// Legacy role map: keep it in sync for callers that invoke without an
		// account id (migration fallback).
		if res.OK && a.Role != "" && s.opt.RoleStore != nil && a.ResourceID != "" {
			s.opt.RoleStore.Set(a.ResourceType, a.ResourceID, a.Role)
		}
		res.OK = res.OK && res.Error == nil
		_ = s.publishProvisionResult(env, res)
	}()
}

func (s *Server) handleDeprovisionMsg(m jetstream.Msg) {
	var env Envelope
	if json.Unmarshal(m.Data(), &env) != nil {
		_ = m.Ack()
		return
	}
	_ = m.Ack()
	var a ProvisionArgs
	if json.Unmarshal(env.Payload, &a) != nil {
		return
	}
	var removed bool
	if s.opt.AccountStore != nil && a.AccountID != "" && a.ResourceID != "" {
		removed = s.opt.AccountStore.RemoveResource(a.AccountID, a.ResourceType, a.ResourceID)
	}
	if a.AccountID == "" && s.opt.RoleStore != nil {
		// legacy deprovision without account: clear the resource_id → role entry
		s.opt.RoleStore.Delete(a.ResourceType, a.ResourceID)
	}
	if h, ok := s.svc.deprovisions[a.ResourceType]; ok && h != nil {
		_ = h(&Ctx{ServiceID: s.svc.ServiceID, Resource: a.ResourceID, Method: "deprovision", AccountID: a.AccountID}, a)
	}
	res := ProvisionResult{OK: true, RequestID: a.RequestID, AccountID: a.AccountID, ResourceType: a.ResourceType, ResourceID: a.ResourceID,
		Details: map[string]any{"removed": removed, "op": "deprovision"}}
	_ = s.publishProvisionResult(env, res)
}

func (s *Server) publishProvisionResult(env Envelope, res ProvisionResult) error {
	raw, _ := json.Marshal(res)
	e := Envelope{Protocol: Version, Type: "provision_result", MsgID: newID(), TS: nowRFC3339(), ServiceID: s.svc.ServiceID,
		CallID: env.CallID, TraceID: env.TraceID, Payload: raw}
	b, _ := json.Marshal(e)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	msg := &nats.Msg{Subject: "agent.res." + s.svc.ServiceID + ".provision_result", Data: b,
		Header: nats.Header{"Nats-Msg-Id": []string{"provision_result:" + res.RequestID}}}
	_, err := s.js.PublishMsg(ctx, msg)
	return err
}

func (s *Server) handleCancel(data []byte) {
	var env Envelope
	if json.Unmarshal(data, &env) != nil || env.CallID == "" {
		return
	}
	s.mu.Lock()
	cancel := s.cancels[env.CallID]
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (s *Server) sendAck(env Envelope, p AckPayload) error {
	return s.publish("ack", env, p)
}

func (s *Server) sendResult(env Envelope, p ResultPayload) error {
	return s.publishEnvelope("result", env, p, "result:"+env.CallID)
}

func (s *Server) publish(kind string, env Envelope, payload any) error {
	return s.publishEnvelope(kind, env, payload, "")
}

func (s *Server) publishEnvelope(kind string, env Envelope, payload any, dedup string) error {
	if s.local {
		if s.localOut != nil {
			s.localOut(kind, env, payload)
		}
		return nil
	}
	if s.js == nil {
		return errors.New("arp: server not connected")
	}
	raw, _ := json.Marshal(payload)
	e := Envelope{Protocol: Version, Type: kind, MsgID: newID(), TS: nowRFC3339(), ServiceID: s.svc.ServiceID,
		CallID: env.CallID, TraceID: env.TraceID, Payload: raw}
	if dedup != "" {
		e.DedupKey = dedup
	}
	b, _ := json.Marshal(e)
	msg := &nats.Msg{Subject: "agent.res." + s.svc.ServiceID + "." + kind, Data: b}
	if dedup != "" {
		msg.Header = nats.Header{"Nats-Msg-Id": []string{dedup}}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := s.js.PublishMsg(ctx, msg)
	return err
}

// Progress publishes a progress update for the current call (called from a
// handler goroutine via Ctx or explicitly).
func (s *Server) Progress(callID, traceID string, p ProgressPayload) error {
	env := Envelope{CallID: callID, TraceID: traceID}
	return s.publish("progress", env, p)
}

// NotifyEvent publishes an Event to agent.res.<sid>.event. targetAccounts are
// the account ids that should receive the event (empty = every account holding
// the resource, per the account store); core maps account_id → agent_id and
// delivers to the bound agents' inboxes.
func (s *Server) NotifyEvent(ctx context.Context, resourceType, resourceID, eventType string, payload any, targetAccounts ...string) error {
	raw, _ := json.Marshal(payload)
	var accounts []string
	if len(targetAccounts) > 0 {
		accounts = append(accounts, targetAccounts...)
	} else if s.opt.AccountStore != nil {
		accounts = s.opt.AccountStore.AccountsForResource(resourceType, resourceID)
	}
	p := EventPayload{ResourceType: resourceType, ResourceID: resourceID, EventType: eventType,
		AccountIDs: accounts, Payload: raw}
	if len(accounts) == 1 {
		p.AccountID = accounts[0]
	}
	return s.publishEvent(ctx, p)
}

func (s *Server) publishEvent(ctx context.Context, p EventPayload) error {
	if s.local {
		if s.localOut != nil {
			s.localOut("event", Envelope{}, p)
		}
		return nil
	}
	if s.js == nil {
		return errors.New("arp: server not connected")
	}
	raw, _ := json.Marshal(p)
	eid := newID()
	env := Envelope{Protocol: Version, Type: TypeEvent, MsgID: eid, EventID: eid, TS: nowRFC3339(),
		ServiceID: s.svc.ServiceID, Payload: raw}
	b, _ := json.Marshal(env)
	msg := &nats.Msg{Subject: "agent.res." + s.svc.ServiceID + ".event", Data: b,
		Header: nats.Header{"Nats-Msg-Id": []string{"event:" + eid}}}
	_, err := s.js.PublishMsg(ctx, msg)
	return err
}

func (s *Service) typeNames() []string {
	out := make([]string, 0, len(s.resourceTypes))
	for _, rt := range s.resourceTypes {
		out = append(out, rt.Type)
	}
	return out
}

func (s *Service) methodNames(rt string) []string {
	var out []string
	for _, me := range s.methods[rt] {
		out = append(out, me.decl.MethodID)
	}
	return out
}

func sanitize(s string) string {
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' || r == '-' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	return b.String()
}

func newID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// DispatchProvision runs a provision handler locally (tests): same semantics
// as the NATS path — ensure account, add the resource to it, sync legacy roles.
func (s *Server) DispatchProvision(a ProvisionArgs) ProvisionResult {
	aid := a.AccountID
	if aid == "" {
		aid = newID()
	}
	a.AccountID = aid
	res := ProvisionResult{OK: true, RequestID: a.RequestID, AccountID: aid, ResourceType: a.ResourceType, ResourceID: a.ResourceID}
	if h := s.svc.provisions[a.ResourceType]; h != nil {
		out, aerr := h(&Ctx{Caller: Caller{}, ServiceID: s.svc.ServiceID, Resource: a.ResourceID, Method: "provision", AccountID: aid}, a)
		if aerr != nil {
			res.OK = false
			res.Error = aerr
			return res
		}
		res = out
		res.RequestID, res.ResourceType, res.ResourceID = a.RequestID, a.ResourceType, a.ResourceID
		if res.AccountID == "" {
			res.AccountID = aid
		}
		if res.Error != nil {
			res.OK = false
			return res
		}
	}
	if _, err := s.ensureAccount(res.AccountID, a.ResourceType, a.ResourceID, a.Role, a.Scope, a.TTLSeconds); err != nil {
		res.OK = false
		res.Error = NewError(ErrInternal, err.Error(), nil)
		return res
	}
	if res.OK && a.Role != "" && s.opt.RoleStore != nil && a.ResourceID != "" {
		s.opt.RoleStore.Set(a.ResourceType, a.ResourceID, a.Role)
	}
	res.OK = res.OK && res.Error == nil
	return res
}

// DispatchDeprovision runs a deprovision handler locally (tests): removes the
// resource from the account (if any) and runs the handler.
func (s *Server) DispatchDeprovision(a ProvisionArgs) {
	if s.opt.AccountStore != nil && a.AccountID != "" && a.ResourceID != "" {
		s.opt.AccountStore.RemoveResource(a.AccountID, a.ResourceType, a.ResourceID)
	}
	if a.AccountID == "" && s.opt.RoleStore != nil {
		s.opt.RoleStore.Delete(a.ResourceType, a.ResourceID)
	}
	if h := s.svc.deprovisions[a.ResourceType]; h != nil {
		_ = h(&Ctx{ServiceID: s.svc.ServiceID, Resource: a.ResourceID, Method: "deprovision", AccountID: a.AccountID}, a)
	}
}
