package arp_test

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"

	"github.com/easydev-org/easy-agent-core/arp"
	"github.com/easydev-org/easy-agent-core/arp/rsdktest"
)

type ExecArgs struct {
	Cmd      string `json:"cmd" validate:"required,minlen=1,maxlen=2000,desc=shell command"`
	TimeoutS int    `json:"timeout_s" validate:"optional,min=1,max=600"`
}

func TestSchemaValidationReportsEveryViolation(t *testing.T) {
	schema := arp.SchemaFromType(reflect.TypeOf(ExecArgs{}))

	ok := arp.ValidateSchema(schema, json.RawMessage(`{"cmd":"ls","timeout_s":30}`))
	if len(ok) != 0 {
		t.Fatalf("expected valid, got %+v", ok)
	}

	// both a missing required field and a wrong type + range
	vs := arp.ValidateSchema(schema, json.RawMessage(`{"timeout_s":"30"}`))
	if len(vs) != 2 {
		t.Fatalf("expected 2 violations, got %d: %+v", len(vs), vs)
	}
	if vs[0].Path != "cmd" || vs[0].Actual != "missing" {
		t.Errorf("violation 0: %+v", vs[0])
	}
	if vs[1].Path != "timeout_s" || vs[1].Expected != "integer" {
		t.Errorf("violation 1: %+v", vs[1])
	}
	if vs[1].Actual != `string("30")` {
		t.Errorf("actual type detail: %+v", vs[1])
	}

	// wrong type for cmd, out of range for timeout, unknown field
	vs = arp.ValidateSchema(schema, json.RawMessage(`{"cmd":123,"timeout_s":9000,"foo":true}`))
	if len(vs) != 3 {
		t.Fatalf("expected 3 violations, got %d: %+v", len(vs), vs)
	}
	byPath := map[string]arp.Violation{}
	for _, v := range vs {
		byPath[v.Path] = v
	}
	if byPath["cmd"].Expected != "string" || byPath["cmd"].Actual != "integer(123)" {
		t.Errorf("cmd violation: %+v", byPath["cmd"])
	}
	if byPath["timeout_s"].Expected != "integer (max 600)" && byPath["timeout_s"].Expected != "integer (min 1, max 600)" {
		t.Errorf("timeout_s violation: %+v", byPath["timeout_s"])
	}
	if byPath["foo"].Expected != "not present" {
		t.Errorf("foo violation: %+v", byPath["foo"])
	}
}

func TestNestedPaths(t *testing.T) {
	schema := map[string]any{"type": "object", "properties": map[string]any{
		"files": map[string]any{"type": "array", "items": map[string]any{
			"type": "object", "properties": map[string]any{"path": map[string]any{"type": "string"}},
			"required": []any{"path"}, "additionalProperties": false,
		}},
	}, "required": []any{"files"}, "additionalProperties": false}
	vs := arp.ValidateSchema(schema, json.RawMessage(`{"files":[{"path":"a"},{"path":5}]}`))
	if len(vs) != 1 || vs[0].Path != "files[1].path" || vs[0].Actual != "integer(5)" {
		t.Fatalf("nested violation: %+v", vs)
	}
}

func TestDispatchTypedHandlerRolesAndIdempotency(t *testing.T) {
	_ = context.Background()
	svc := arp.New("demo-res", "0.0.1")
	svc.Resource(arp.ResourceType{Type: "demo", Description: "demo", Stateful: true})
	svc.Roles("demo", map[string]arp.Role{"admin": {Level: 30}, "dev": {Level: 20}})
	arp.TypedMethod(svc, "demo", arp.Method{MethodID: "exec", Effect: "write", RequiredRole: "dev"}, func(ctx *arp.Ctx, a ExecArgs) (any, *arp.Error) {
		return map[string]any{"cmd": a.Cmd}, nil
	})
	arp.TypedMethod(svc, "demo", arp.Method{MethodID: "admin_only", Effect: "dangerous", RequiredRole: "admin"}, func(ctx *arp.Ctx, a ExecArgs) (any, *arp.Error) {
		return map[string]any{"ok": true}, nil
	})

	_ = context.Background()
	accts := arp.NewMemoryAccountStore()
	accts.PutAccount("acc-dev")
	_ = accts.PutResource("acc-dev", arp.ResourceBinding{ResourceType: "demo", ResourceID: "d1", Role: "dev"})
	accts.PutAccount("acc-admin")
	_ = accts.PutResource("acc-admin", arp.ResourceBinding{ResourceType: "demo", ResourceID: "d-admin", Role: "admin"})
	h := rsdktest.New(svc, arp.Options{AccountStore: accts})

	rsdktest.ValidateManifest(t, svc.Manifest())

	// valid call
	rp := h.Call("acc-dev", "c1", "demo", "d1", "exec", map[string]any{"cmd": "ls"})
	if !rp.OK || rp.Role != "dev" {
		t.Fatalf("valid call: %+v", rp)
	}

	// invalid args: must be invalid_args with violations, handler not called
	rp = h.Call("acc-dev", "c2", "demo", "d1", "exec", map[string]any{"cmd": 42})
	rsdktest.ExpectInvalidArgs(t, rp, "cmd")

	// account does not hold the resource -> forbidden denied_by=resource
	rp = h.Call("acc-dev", "c3", "demo", "d1-unknown", "exec", map[string]any{"cmd": "ls"})
	if rp.OK || rp.Error == nil || rp.Error.Code != arp.ErrForbidden {
		t.Fatalf("expected forbidden, got %+v", rp)
	}
	if rp.Error.Details["denied_by"] != "resource" || rp.Error.Details["required_role"] != "dev" {
		t.Fatalf("forbidden details: %+v", rp.Error.Details)
	}

	// role hierarchy: dev cannot call admin_only, admin can
	rp = h.Call("acc-dev", "c4", "demo", "d1", "admin_only", map[string]any{"cmd": "x"})
	if rp.OK || rp.Error == nil || rp.Error.Code != arp.ErrForbidden {
		t.Fatalf("dev called admin_only: %+v", rp)
	}
	rp = h.Call("acc-admin", "c5", "demo", "d-admin", "admin_only", map[string]any{"cmd": "x"})
	if !rp.OK {
		t.Fatalf("admin call: %+v", rp)
	}

	// no account id at all -> forbidden (no legacy role fallback)
	rp = h.CallNoAccount("c5b", "demo", "d1", "exec", map[string]any{"cmd": "ls"})
	if rp.OK || rp.Error == nil || rp.Error.Code != arp.ErrForbidden {
		t.Fatalf("no-account call must be forbidden: %+v", rp)
	}

	// unknown method -> api_changed with known_methods
	rp = h.Call("acc-dev", "c6", "demo", "d1", "nope", map[string]any{})
	if rp.OK || rp.Error == nil || rp.Error.Code != arp.ErrAPIChanged {
		t.Fatalf("unknown method: %+v", rp)
	}

	// idempotency: same key returns stored result without running handler again
	idem := arp.NewMemoryIdempotency(100)
	calls := 0
	svc2 := arp.New("demo-res", "0.0.1")
	svc2.Resource(arp.ResourceType{Type: "demo", Stateful: true})
	arp.TypedMethod(svc2, "demo", arp.Method{MethodID: "exec", Effect: "write"}, func(ctx *arp.Ctx, a ExecArgs) (any, *arp.Error) {
		calls++
		return map[string]any{"n": calls}, nil
	})
	h3 := rsdktest.New(svc2, arp.Options{Idempotency: idem})
	raw, _ := json.Marshal(map[string]any{"cmd": "ls"})
	r1 := h3.Server.Dispatch(arp.Caller{}, "call-1", "demo", "d1", "exec", raw, "idem-1", 0)
	r2 := h3.Server.Dispatch(arp.Caller{}, "call-2", "demo", "d1", "exec", raw, "idem-1", 0)
	if !r1.OK || !r2.OK {
		t.Fatalf("idem results: %+v %+v", r1, r2)
	}
	if string(r1.Result) != string(r2.Result) {
		t.Fatalf("idempotent result differs: %s vs %s", r1.Result, r2.Result)
	}
	if calls != 1 {
		t.Fatalf("handler ran %d times, want 1", calls)
	}
}
