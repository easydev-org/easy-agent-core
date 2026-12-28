// Package rsdktest gives resource service authors an in-memory test harness:
// build the same arp.Service you serve, wrap it in a LocalServer, and call
// Dispatch to exercise validation, roles, idempotency and handlers without
// NATS.
package rsdktest

import (
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/easydev-org/easy-agent-core/arp"
)

// Harness wraps an arp.Service for tests.
type Harness struct {
	*arp.Server
	mu      sync.Mutex
	results map[string]arp.ResultPayload
	acks    []arp.AckPayload
	events  []arp.EventPayload
}

// New wraps svc in a local (NATS-free) server.
func New(svc *arp.Service, opt arp.Options) *Harness {
	h := &Harness{results: map[string]arp.ResultPayload{}}
	h.Server = arp.NewLocalServer(svc, opt, func(kind string, env arp.Envelope, payload any) {
		h.mu.Lock()
		defer h.mu.Unlock()
		switch kind {
		case "result":
			if rp, ok := payload.(arp.ResultPayload); ok {
				h.results[env.CallID] = rp
			}
		case "ack":
			if ap, ok := payload.(arp.AckPayload); ok {
				h.acks = append(h.acks, ap)
			}
		case "event":
			if ep, ok := payload.(arp.EventPayload); ok {
				h.events = append(h.events, ep)
			}
		}
	})
	return h
}

// Call invokes a method as the given account (the role is resolved from the
// account's resource list in the service's AccountStore). The first argument
// is the account id (formerly the agent id; core injects account ids into
// invokes and never sends agent ids).
func (h *Harness) Call(accountID, callID, resourceType, resourceID, method string, args any) arp.ResultPayload {
	raw, _ := json.Marshal(args)
	return h.Server.DispatchAccount(arp.Caller{}, callID, accountID, resourceType, resourceID, method, raw, "", 0)
}

// CallNoAccount invokes with no account id (all role-requiring methods are
// forbidden; useful to assert that unescorted calls cannot reach handlers).
func (h *Harness) CallNoAccount(callID, resourceType, resourceID, method string, args any) arp.ResultPayload {
	raw, _ := json.Marshal(args)
	return h.Server.Dispatch(arp.Caller{}, callID, resourceType, resourceID, method, raw, "", 0)
}

// CallRaw is Call with already-encoded JSON args.
func (h *Harness) CallRaw(accountID, callID, rt, rid, method string, raw json.RawMessage) arp.ResultPayload {
	return h.Server.DispatchAccount(arp.Caller{}, callID, accountID, rt, rid, method, raw, "", 0)
}

// Events returns emitted events.
func (h *Harness) Events() []arp.EventPayload {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]arp.EventPayload(nil), h.events...)
}

// ValidateManifest checks manifest invariants (conformance).
func ValidateManifest(t *testing.T, m arp.Manifest) {
	t.Helper()
	if m.ServiceID == "" {
		t.Fatal("manifest: missing service_id")
	}
	if m.InterfaceVersion == "" {
		t.Fatal("manifest: missing interface_version")
	}
	if len(m.ResourceTypes) == 0 {
		t.Fatal("manifest: no resource types")
	}
	for _, rt := range m.ResourceTypes {
		if rt.Type == "" {
			t.Fatal("manifest: resource type with empty type")
		}
		seen := map[string]bool{}
		for _, me := range rt.Methods {
			if me.MethodID == "" {
				t.Fatalf("manifest: %s has method with empty method_id", rt.Type)
			}
			if seen[me.MethodID] {
				t.Fatalf("manifest: %s has duplicate method %s", rt.Type, me.MethodID)
			}
			seen[me.MethodID] = true
			if me.ParamsSchema == nil {
				t.Fatalf("manifest: %s.%s missing params_schema", rt.Type, me.MethodID)
			}
			if me.RequiredRole != "" {
				if _, ok := rt.Roles[me.RequiredRole]; !ok {
					t.Fatalf("manifest: %s.%s requires unknown role %q", rt.Type, me.MethodID, me.RequiredRole)
				}
			}
		}
	}
}

// ExpectInvalidArgs asserts the result is invalid_args with violations.
func ExpectInvalidArgs(t *testing.T, rp arp.ResultPayload, wantPath string) {
	t.Helper()
	if rp.OK || rp.Error == nil {
		t.Fatalf("expected invalid_args, got ok=%v err=%v", rp.OK, rp.Error)
	}
	if rp.Error.Code != arp.ErrInvalidArgs {
		t.Fatalf("expected code invalid_args, got %q (%s)", rp.Error.Code, rp.Error.Message)
	}
	if wantPath == "" {
		return
	}
	vs, _ := rp.Error.Details["violations"].([]arp.Violation)
	found := false
	for _, v := range vs {
		if v.Path == wantPath {
			found = true
		}
	}
	if !found {
		t.Fatalf("no violation at path %q; got %+v", wantPath, vs)
	}
}

var _ = time.Second
