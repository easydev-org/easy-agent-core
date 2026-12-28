package arp_test

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/easydev-org/easy-agent-core/arp"
)

type acctArgs struct {
	Cmd string `json:"cmd" validate:"required,minlen=1"`
}

func newAccountService() (*arp.Service, *arp.MemoryAccountStore) {
	svc := arp.New("acct-res", "0.0.1")
	svc.Resource(arp.ResourceType{Type: "ws", Stateful: true})
	svc.Roles("ws", map[string]arp.Role{"user": {Level: 10}, "admin": {Level: 30}})
	arp.TypedMethod(svc, "ws", arp.Method{MethodID: "exec", Effect: "write", RequiredRole: "user"},
		func(ctx *arp.Ctx, a acctArgs) (any, *arp.Error) {
			return map[string]any{"cmd": a.Cmd, "account": ctx.AccountID, "role": ctx.Role}, nil
		})
	arp.TypedMethod(svc, "ws", arp.Method{MethodID: "admin", Effect: "dangerous", RequiredRole: "admin"},
		func(ctx *arp.Ctx, a acctArgs) (any, *arp.Error) {
			return map[string]any{"ok": true}, nil
		})
	arp.Provision(svc, "ws", func(ctx *arp.Ctx, a arp.ProvisionArgs) (arp.ProvisionResult, *arp.Error) {
		return arp.ProvisionResult{OK: true, AccountID: a.AccountID, ResourceID: a.ResourceID,
			Details: map[string]any{"role": a.Role}}, nil
	})
	arp.Deprovision(svc, "ws", func(ctx *arp.Ctx, a arp.ProvisionArgs) *arp.Error { return nil })
	return svc, arp.NewMemoryAccountStore()
}

func TestAccountProvisionAndInvoke(t *testing.T) {
	svc, accts := newAccountService()
	srv := arp.NewLocalServer(svc, arp.Options{AccountStore: accts}, nil)

	// provision with empty account_id creates an account and returns its id
	res := srv.DispatchProvision(arp.ProvisionArgs{RequestID: "r1", ResourceType: "ws", ResourceID: "ws-1", Role: "user"})
	if !res.OK || res.AccountID == "" {
		t.Fatalf("provision create: %+v", res)
	}
	acctA := res.AccountID
	if b, ok := accts.FindResource(acctA, "ws", "ws-1"); !ok || b.Role != "user" {
		t.Fatalf("resource not recorded on account: %+v ok=%v", b, ok)
	}

	// second provision with that account_id adds another resource to it
	res2 := srv.DispatchProvision(arp.ProvisionArgs{RequestID: "r2", AccountID: acctA, ResourceType: "ws", ResourceID: "ws-2", Role: "admin"})
	if !res2.OK || res2.AccountID != acctA {
		t.Fatalf("provision add: %+v", res2)
	}
	got, ok := accts.GetAccount(acctA)
	if !ok || len(got.Resources) != 2 {
		t.Fatalf("account resources: %+v", got)
	}

	raw, _ := json.Marshal(map[string]any{"cmd": "ls"})
	// account A can call exec on ws-1 with role user; ctx.AccountID carries account id
	rp := srv.DispatchAccount(arp.Caller{}, "c1", acctA, "ws", "ws-1", "exec", raw, "", 0)
	if !rp.OK || !strings.Contains(string(rp.Result), `"account":"`+acctA+`"`) || rp.Role != "user" {
		t.Fatalf("account A exec ws-1: %+v %s", rp.Error, rp.Result)
	}
	// admin role on ws-2 for the same account
	rp = srv.DispatchAccount(arp.Caller{}, "c2", acctA, "ws", "ws-2", "admin", raw, "", 0)
	if !rp.OK {
		t.Fatalf("account A admin ws-2: %+v", rp.Error)
	}
	// account A cannot call ws-3 (not in its resource list)
	rp = srv.DispatchAccount(arp.Caller{}, "c3", acctA, "ws", "ws-3", "exec", raw, "", 0)
	if rp.OK || rp.Error == nil || rp.Error.Code != arp.ErrForbidden {
		t.Fatalf("expected forbidden for unheld resource: %+v", rp)
	}
	// unknown account id => forbidden
	rp = srv.DispatchAccount(arp.Caller{}, "c4", "acct-nope", "ws", "ws-1", "exec", raw, "", 0)
	if rp.OK || rp.Error == nil || rp.Error.Code != arp.ErrForbidden {
		t.Fatalf("expected forbidden for unknown account: %+v", rp)
	}
	// wrong role: ws-1 is "user", admin method forbidden
	rp = srv.DispatchAccount(arp.Caller{}, "c5", acctA, "ws", "ws-1", "admin", raw, "", 0)
	if rp.OK || rp.Error == nil || rp.Error.Code != arp.ErrForbidden {
		t.Fatalf("expected forbidden for insufficient role: %+v", rp)
	}

	// sharing: a second account can also hold ws-1 (independent role)
	res3 := srv.DispatchProvision(arp.ProvisionArgs{RequestID: "r3", ResourceType: "ws", ResourceID: "ws-1", Role: "admin"})
	if !res3.OK || res3.AccountID == "" || res3.AccountID == acctA {
		t.Fatalf("provision second account: %+v", res3)
	}
	acctB := res3.AccountID
	rp = srv.DispatchAccount(arp.Caller{}, "c6", acctB, "ws", "ws-1", "admin", raw, "", 0)
	if !rp.OK {
		t.Fatalf("account B admin ws-1: %+v", rp.Error)
	}
	if ids := accts.AccountsForResource("ws", "ws-1"); len(ids) != 2 {
		t.Fatalf("accounts for ws-1: %v", ids)
	}

	// deprovision removes the resource from account A only
	srv.DispatchDeprovision(arp.ProvisionArgs{AccountID: acctA, ResourceType: "ws", ResourceID: "ws-1"})
	if _, ok := accts.FindResource(acctA, "ws", "ws-1"); ok {
		t.Fatal("ws-1 still on account A after deprovision")
	}
	rp = srv.DispatchAccount(arp.Caller{}, "c7", acctA, "ws", "ws-1", "exec", raw, "", 0)
	if rp.OK || rp.Error == nil || rp.Error.Code != arp.ErrForbidden {
		t.Fatalf("expected forbidden after deprovision: %+v", rp)
	}
	// account B still holds ws-1
	rp = srv.DispatchAccount(arp.Caller{}, "c8", acctB, "ws", "ws-1", "exec", raw, "", 0)
	if !rp.OK {
		t.Fatalf("account B should still hold ws-1: %+v", rp.Error)
	}
	// other resource ws-2 still on account A
	rp = srv.DispatchAccount(arp.Caller{}, "c9", acctA, "ws", "ws-2", "exec", raw, "", 0)
	if !rp.OK {
		t.Fatalf("account A should still hold ws-2: %+v", rp.Error)
	}
}

func TestAccountNoHandlerServiceStillRegisters(t *testing.T) {
	// A service with no provision handler still gets account/resource bookkeeping.
	svc := arp.New("plain-res", "0.0.1")
	svc.Resource(arp.ResourceType{Type: "item"})
	svc.Roles("item", map[string]arp.Role{"user": {Level: 10}})
	arp.TypedMethod(svc, "item", arp.Method{MethodID: "get", RequiredRole: "user"},
		func(ctx *arp.Ctx, a acctArgs) (any, *arp.Error) { return map[string]any{"ok": true}, nil })
	accts := arp.NewMemoryAccountStore()
	srv := arp.NewLocalServer(svc, arp.Options{AccountStore: accts}, nil)
	res := srv.DispatchProvision(arp.ProvisionArgs{RequestID: "r", AccountID: "acc-1", ResourceType: "item", ResourceID: "i-1", Role: "user"})
	if !res.OK || res.AccountID != "acc-1" {
		t.Fatalf("provision: %+v", res)
	}
	raw := json.RawMessage(`{"cmd":"x"}`)
	if rp := srv.DispatchAccount(arp.Caller{}, "c", "acc-1", "item", "i-1", "get", raw, "", 0); !rp.OK {
		t.Fatalf("invoke: %+v", rp.Error)
	}
}

func TestAccountEventsCarryAccountIDs(t *testing.T) {
	svc, accts := newAccountService()
	var events []arp.EventPayload
	srv := arp.NewLocalServer(svc, arp.Options{AccountStore: accts}, func(kind string, env arp.Envelope, payload any) {
		if kind == "event" {
			if ep, ok := payload.(arp.EventPayload); ok {
				events = append(events, ep)
			}
		}
	})
	srv.DispatchProvision(arp.ProvisionArgs{AccountID: "acc-1", ResourceType: "ws", ResourceID: "shared", Role: "user"})
	srv.DispatchProvision(arp.ProvisionArgs{AccountID: "acc-2", ResourceType: "ws", ResourceID: "shared", Role: "user"})
	// broadcast: every account holding the resource gets the event
	_ = srv.NotifyEvent(t.Context(), "ws", "shared", "state_changed", map[string]any{"state": "running"})
	// targeted: only the given account
	_ = srv.NotifyEvent(t.Context(), "ws", "shared", "state_changed", map[string]any{"state": "frozen"}, "acc-2")
	if len(events) != 2 {
		t.Fatalf("events: %+v", events)
	}
	if len(events[0].AccountIDs) != 2 || events[0].AccountIDs[0] != "acc-1" || events[0].AccountIDs[1] != "acc-2" {
		t.Fatalf("broadcast accounts: %+v", events[0])
	}
	if events[1].AccountID != "acc-2" || len(events[1].AccountIDs) != 1 {
		t.Fatalf("targeted accounts: %+v", events[1])
	}
}

func TestAccountStoreNoHandlerProvisionCreateAccount(t *testing.T) {
	// Provision with no handler and no resource_id creates the account only.
	svc, accts := newAccountService()
	_ = svc
	plain := arp.New("plain-res", "0.0.1")
	plain.Resource(arp.ResourceType{Type: "item"})
	srv := arp.NewLocalServer(plain, arp.Options{AccountStore: accts}, nil)
	res := srv.DispatchProvision(arp.ProvisionArgs{RequestID: "reg", AccountID: "acc-empty"})
	if !res.OK || res.AccountID != "acc-empty" {
		t.Fatalf("register empty account: %+v", res)
	}
	if _, ok := accts.GetAccount("acc-empty"); !ok {
		t.Fatal("account not created")
	}
	// deprovision of an unknown resource still succeeds and reports removed=false
	srv.DispatchDeprovision(arp.ProvisionArgs{AccountID: "acc-empty", ResourceType: "item", ResourceID: "x"})
}

func TestProvisionArgsHaveNoAgentIdentity(t *testing.T) {
	raw, _ := json.Marshal(arp.ProvisionArgs{AccountID: "acc-1", ResourceType: "ws", ResourceID: "w"})
	s := string(raw)
	for _, forbidden := range []string{"requested_by", "agent_id", "owner_agent"} {
		if strings.Contains(s, forbidden) {
			t.Fatalf("ProvisionArgs must not carry %q: %s", forbidden, s)
		}
	}
}
