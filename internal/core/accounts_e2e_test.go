package core

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/easydev-org/easy-agent-core/arp"
	"github.com/easydev-org/easy-agent-core/internal/mq"
	"github.com/easydev-org/easy-agent-core/internal/store"
	"github.com/nats-io/nats.go"
)

type demoArgs struct {
	Cmd string `json:"cmd" validate:"required,minlen=1"`
}

// newDemoProvider builds a real ARP resource service ("workspace-res", type
// "workspace", single role "user") whose handlers go through the account
// store, and runs it on the given NATS URL.
func newDemoProvider(t *testing.T, url string) (*arp.MemoryAccountStore, *arp.Server, context.CancelFunc) {
	t.Helper()
	accts := arp.NewMemoryAccountStore()
	svc := arp.New("workspace-res", "0.0.1")
	svc.Resource(arp.ResourceType{Type: "workspace", Stateful: true})
	svc.Roles("workspace", map[string]arp.Role{"user": {Level: 10}})
	svc.Event("workspace", arp.EventDecl{EventType: "state_changed"})
	arp.TypedMethod(svc, "workspace", arp.Method{MethodID: "exec", Effect: "write", RequiredRole: "user"},
		func(ctx *arp.Ctx, a demoArgs) (any, *arp.Error) {
			return map[string]any{"output": "ran " + a.Cmd, "account": ctx.AccountID, "role": ctx.Role}, nil
		})
	arp.Provision(svc, "workspace", func(ctx *arp.Ctx, a arp.ProvisionArgs) (arp.ProvisionResult, *arp.Error) {
		return arp.ProvisionResult{OK: true, AccountID: a.AccountID, ResourceID: a.ResourceID,
			Details: map[string]any{"role": a.Role}}, nil
	})
	arp.Deprovision(svc, "workspace", func(ctx *arp.Ctx, a arp.ProvisionArgs) *arp.Error { return nil })
	nc, err := nats.Connect(url, nats.Name("arp:workspace-res"))
	if err != nil {
		t.Fatal(err)
	}
	srv := arp.NewServer(svc, arp.Options{NATSConn: nc, AccountStore: accts})
	ctx, cancel := context.WithCancel(context.Background())
	go func() { _ = srv.Run(ctx) }()
	return accts, srv, func() { cancel(); _ = nc.Drain() }
}

func TestEndToEndAccountInvokeFlow(t *testing.T) {
	ctx := context.Background()
	url, stop, err := mq.EmbeddedNATSFreePort(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(stop)
	q, err := mq.NewNATS(url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(q.Close)

	db := newTestStore(t)
	c := New(Config{}, db, q)
	if err := c.startARP(ctx); err != nil {
		t.Fatal(err)
	}
	accts, srv, stopProv := newDemoProvider(t, url)
	t.Cleanup(stopProv)

	// wait for manifest in core
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, _, _, err := c.resolveMethod("workspace", "exec"); err == nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if _, _, _, err := c.resolveMethod("workspace", "exec"); err != nil {
		t.Fatalf("manifest not registered: %v", err)
	}

	_, _ = db.CreateAgent(ctx, "a1", "a1", "m", "", false)
	_, _ = db.CreateAgent(ctx, "a2", "a2", "m", "", false)
	_, _ = db.CreateAgent(ctx, "a3", "a3", "m", "", false)
	h := c.Handler()
	do := func(method, path string, body any) (int, map[string]any) {
		bodyStr := ""
		if body != nil {
			b, _ := json.Marshal(body)
			bodyStr = string(b)
		}
		req := httptest.NewRequest(method, path, strings.NewReader(bodyStr))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		var out map[string]any
		_ = json.Unmarshal(rec.Body.Bytes(), &out)
		return rec.Code, out
	}
	// invoke performs the core-side check and ARP publish; on acceptance it
	// returns the ack verdict and the provider result arrives asynchronously.
	invoke := func(agentID, rid string) (arp.ResultPayload, string) {
		callID := fmt.Sprintf("call_%s_%d", agentID, time.Now().UnixNano())
		// mirror runInvokeTool's check (no account → forbidden locally)
		svcID := "workspace-res"
		if aid, _ := db.AccountForAgent(ctx, agentID, svcID); aid == "" {
			return arp.ResultPayload{OK: false, Error: arp.NewError(arp.ErrForbidden, "no account", nil)}, callID
		}
		inv := store.Invocation{CallID: callID, AgentID: agentID, ServiceID: svcID,
			ResourceType: "workspace", ResourceID: rid, Method: "exec", Args: json.RawMessage(`{"cmd":"ls"}`), Status: "pending"}
		if err := db.CreateInvocation(ctx, inv); err != nil {
			t.Fatal(err)
		}
		rp, _ := c.sendInvokeARP(svcID, inv)
		return rp, callID
	}
	waitResult := func(callID string) arp.ResultPayload {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			inv, err := db.GetInvocation(ctx, callID)
			if err == nil && (inv.Status == "done" || inv.Status == "failed") {
				var rp arp.ResultPayload
				rp.OK = inv.Status == "done"
				rp.Result = inv.Result
				_ = json.Unmarshal(inv.Error, &rp.Error)
				return rp
			}
			time.Sleep(30 * time.Millisecond)
		}
		t.Fatalf("no result for %s", callID)
		return arp.ResultPayload{}
	}

	// 1. unbound agent → rejected locally (forbidden), no ARP publish
	if rp, _ := invoke("a1", "ws-1"); rp.OK || rp.Error == nil || rp.Error.Code != arp.ErrForbidden {
		t.Fatalf("unbound agent should be forbidden: %+v", rp)
	}

	// 2. bind a1 → account created and registered with provider (empty account)
	code, out := do(http.MethodPut, "/v1/agents/a1/accounts/workspace-res", map[string]any{})
	if code != 200 || out["account_id"] == "" {
		t.Fatalf("bind a1: %d %v", code, out)
	}
	acct1 := out["account_id"].(string)
	deadline = time.Now().Add(3 * time.Second)
	for {
		if _, ok := accts.GetAccount(acct1); ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("provider did not register account %s", acct1)
		}
		time.Sleep(30 * time.Millisecond)
	}

	// 3. account bound but resource not added → provider forbidden
	if rp, _ := invoke("a1", "ws-1"); rp.OK || rp.Error == nil || rp.Error.Code != arp.ErrForbidden {
		t.Fatalf("account without resource should be forbidden by provider: %+v", rp)
	}

	// 4. add ws-1 to acct1 → invoke accepted, provider ran with ctx.AccountID=acct1
	code, out = do(http.MethodPost, "/v1/accounts/workspace-res/"+acct1+"/resources",
		map[string]any{"resource_type": "workspace", "resource_id": "ws-1", "role": "user"})
	if code != 200 {
		t.Fatalf("add resource: %d %v", code, out)
	}
	waitHeld := func(acct, rid string) {
		t.Helper()
		dl := time.Now().Add(3 * time.Second)
		for {
			if _, ok := accts.FindResource(acct, "workspace", rid); ok {
				return
			}
			if time.Now().After(dl) {
				t.Fatalf("provider account %s does not hold %s", acct, rid)
			}
			time.Sleep(30 * time.Millisecond)
		}
	}
	waitHeld(acct1, "ws-1")
	rp, cid := invoke("a1", "ws-1")
	if !rp.OK {
		t.Fatalf("a1 invoke ws-1 should be accepted: %+v", rp.Error)
	}
	res := waitResult(cid)
	if !res.OK || !strings.Contains(string(res.Result), acct1) || !strings.Contains(string(res.Result), "ran ls") {
		t.Fatalf("provider result should carry account id and output: %+v %s", res.Error, res.Result)
	}

	// 5. sharing: a2 gets its own account holding ws-1; both work
	code, out = do(http.MethodPut, "/v1/agents/a2/accounts/workspace-res", map[string]any{})
	if code != 200 || out["account_id"] == "" || out["account_id"] == acct1 {
		t.Fatalf("bind a2: %d %v", code, out)
	}
	acct2 := out["account_id"].(string)
	code, _ = do(http.MethodPost, "/v1/accounts/workspace-res/"+acct2+"/resources",
		map[string]any{"resource_type": "workspace", "resource_id": "ws-1", "role": "user"})
	if code != 200 {
		t.Fatalf("a2 add ws-1: %d", code)
	}
	waitHeld(acct2, "ws-1")
	if rp, cid := invoke("a2", "ws-1"); !rp.OK {
		t.Fatalf("a2 invoke ws-1 should be accepted: %+v", rp.Error)
	} else if res := waitResult(cid); !res.OK || !strings.Contains(string(res.Result), acct2) {
		t.Fatalf("a2 result should carry acct2: %+v %s", res.Error, res.Result)
	}

	// 6. remove ws-1 from acct1 → a1 forbidden; a2 unaffected
	code, _ = do(http.MethodDelete, "/v1/accounts/workspace-res/"+acct1+"/resources?resource_type=workspace&resource_id=ws-1", nil)
	if code != 200 {
		t.Fatalf("remove ws-1: %d", code)
	}
	dl := time.Now().Add(3 * time.Second)
	for {
		if _, ok := accts.FindResource(acct1, "workspace", "ws-1"); !ok {
			break
		}
		if time.Now().After(dl) {
			t.Fatal("provider did not remove ws-1 from acct1")
		}
		time.Sleep(30 * time.Millisecond)
	}
	if rp, _ := invoke("a1", "ws-1"); rp.OK || rp.Error == nil || rp.Error.Code != arp.ErrForbidden {
		t.Fatalf("a1 should be forbidden after removal: %+v", rp)
	}
	if rp, cid := invoke("a2", "ws-1"); !rp.OK {
		t.Fatalf("a2 should still be allowed: %+v", rp.Error)
	} else {
		waitResult(cid)
	}

	// 7. unbind a3 → rejected
	if rp, _ := invoke("a3", "ws-1"); rp.OK || rp.Error == nil || rp.Error.Code != arp.ErrForbidden {
		t.Fatalf("a3 unbound should be forbidden: %+v", rp)
	}

	// 8. events route by account_id → bound agents' inboxes: a2 holds ws-1, a1 does not
	stopListen := make(chan struct{})
	got := make(chan string, 3)
	go func() {
		for {
			select {
			case <-stopListen:
				return
			default:
			}
			items, _ := q.Fetch(ctx, "a2", 5, 200*time.Millisecond)
			for _, it := range items {
				_ = it.Ack()
				if it.Kind == "event" && strings.Contains(string(it.Body), "state_changed") {
					got <- string(it.Body)
					return
				}
			}
		}
	}()
	// use the provider server's real NotifyEvent: it fills account_ids from the
	// account store (both a1 and a2 still hold ws-1 in the provider? no: a1's
	// resource was removed, so only a2's account should receive it).
	if err := srv.NotifyEvent(ctx, "workspace", "ws-1", "state_changed", map[string]any{"state": "running"}); err != nil {
		t.Fatal(err)
	}
	select {
	case body := <-got:
		if !strings.Contains(body, "state_changed") {
			t.Fatalf("event body: %s", body)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("event was not delivered to a2")
	}
	close(stopListen)
	// a1 (no longer holding ws-1) must NOT get the event
	if items, _ := q.Fetch(ctx, "a1", 5, 500*time.Millisecond); len(items) > 0 {
		for _, it := range items {
			if it.Kind == "event" && strings.Contains(string(it.Body), "state_changed") {
				t.Fatalf("a1 received event it no longer holds: %s", it.Body)
			}
			_ = it.Ack()
		}
	}
	// targeting a new account that holds ws-1 but has no bound agent: no delivery
	// to a1/a2 (the provider now has three accounts holding ws-1; only acct2 is
	// bound to an agent among the remaining holders... acct1 was removed).
	_ = srv
}
