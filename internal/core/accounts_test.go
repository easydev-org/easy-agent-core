package core

import (
	"context"
	"testing"

	"github.com/easydev-org/easy-agent-core/arp"
	"github.com/easydev-org/easy-agent-core/internal/store"
)

func newTestStore(t *testing.T) *store.Store {
	t.Helper()
	db, err := store.Open(context.Background(), t.TempDir()+"/test.db")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Migrate(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	return db
}

func TestAccountBindingsStrict1to1(t *testing.T) {
	ctx := context.Background()
	db := newTestStore(t)
	// no binding → no account
	aid, err := db.AccountForAgent(ctx, "a1", "workspace-res")
	if err != nil || aid != "" {
		t.Fatalf("unbound account should be empty: %q %v", aid, err)
	}
	// bind one account per (agent, service)
	if err := db.BindAccount(ctx, "a1", "workspace-res", "acc-1"); err != nil {
		t.Fatal(err)
	}
	if aid, _ = db.AccountForAgent(ctx, "a1", "workspace-res"); aid != "acc-1" {
		t.Fatalf("account: %q", aid)
	}
	// a different service on the same agent is independent
	if aid, _ = db.AccountForAgent(ctx, "a1", "web-res"); aid != "" {
		t.Fatalf("other service should be unbound: %q", aid)
	}
	// rebinding replaces the single account (strict 1:1)
	if err := db.BindAccount(ctx, "a1", "workspace-res", "acc-2"); err != nil {
		t.Fatal(err)
	}
	bs, err := db.ListAccountBindings(ctx, "a1")
	if err != nil || len(bs) != 1 || bs[0].AccountID != "acc-2" {
		t.Fatalf("bindings after rebind: %+v %v", bs, err)
	}
	// explicit NULL binding keeps the row but clears the account
	if err := db.BindAccount(ctx, "a1", "workspace-res", ""); err != nil {
		t.Fatal(err)
	}
	b, found, err := db.GetAccountBinding(ctx, "a1", "workspace-res")
	if err != nil || !found || b.AccountID != "" {
		t.Fatalf("NULL binding: %+v found=%v err=%v", b, found, err)
	}
	// unbind removes the row
	if ok, err := db.UnbindAccount(ctx, "a1", "workspace-res"); err != nil || !ok {
		t.Fatalf("unbind: %v %v", ok, err)
	}
	if _, found, _ = db.GetAccountBinding(ctx, "a1", "workspace-res"); found {
		t.Fatal("binding still present after unbind")
	}
}

func TestAccountResourceCacheAndSharing(t *testing.T) {
	ctx := context.Background()
	db := newTestStore(t)
	// two accounts hold the same workspace resource (sharing)
	_ = db.UpsertAccount(ctx, "workspace-res", "acc-a")
	_ = db.UpsertAccount(ctx, "workspace-res", "acc-b")
	_ = db.PutAccountResource(ctx, "workspace-res", "acc-a", store.AccountResource{ResourceType: "workspace", ResourceID: "ws-shared", Role: "user"})
	_ = db.PutAccountResource(ctx, "workspace-res", "acc-b", store.AccountResource{ResourceType: "workspace", ResourceID: "ws-shared", Role: "user"})
	rows, err := db.AccountsHoldingResource(ctx, "workspace", "ws-shared")
	if err != nil || len(rows) != 2 {
		t.Fatalf("holders: %+v %v", rows, err)
	}
	// removing from one account leaves the other's access intact
	removed, err := db.RemoveAccountResource(ctx, "acc-a", "workspace", "ws-shared")
	if err != nil || !removed {
		t.Fatalf("remove: %v %v", removed, err)
	}
	rows, _ = db.AccountsHoldingResource(ctx, "workspace", "ws-shared")
	if len(rows) != 1 || rows[0].AccountID != "acc-b" {
		t.Fatalf("holders after remove: %+v", rows)
	}
	// agents for account
	_ = db.BindAccount(ctx, "agent-b", "workspace-res", "acc-b")
	agents, _ := db.AgentsForAccount(ctx, "workspace-res", "acc-b")
	if len(agents) != 1 || agents[0] != "agent-b" {
		t.Fatalf("agents: %v", agents)
	}
}

func TestMigrateGrantsToAccountsIdempotent(t *testing.T) {
	ctx := context.Background()
	db := newTestStore(t)
	_ = db.Grant(ctx, store.Grant{AgentID: "a1", ResourceType: "workspace", ResourceID: "ws-1", Role: "user"})
	_ = db.Grant(ctx, store.Grant{AgentID: "a1", ResourceType: "workspace", ResourceID: "ws-2", Role: "user"})
	_ = db.Grant(ctx, store.Grant{AgentID: "a2", ResourceType: "web", ResourceID: "web", Role: "watcher"})
	serviceOf := map[string]string{"workspace": "workspace-res", "web": "web-res"}
	n, err := db.MigrateGrantsToAccounts(ctx, serviceOf)
	if err != nil || n != 3 {
		t.Fatalf("migrate: n=%d err=%v", n, err)
	}
	// a1 has exactly one account on workspace-res holding both workspaces
	aid1, _ := db.AccountForAgent(ctx, "a1", "workspace-res")
	if aid1 == "" {
		t.Fatal("a1 has no account")
	}
	res, _ := db.ListAccountResources(ctx, aid1)
	if len(res) != 2 {
		t.Fatalf("a1 resources: %+v", res)
	}
	aid2, _ := db.AccountForAgent(ctx, "a2", "web-res")
	if aid2 == "" || aid2 == aid1 {
		t.Fatalf("a2 account: %q (a1=%q)", aid2, aid1)
	}
	// idempotent: second run does not create new accounts/resources
	n2, err := db.MigrateGrantsToAccounts(ctx, serviceOf)
	if err != nil || n2 != 3 {
		t.Fatalf("second migrate: n=%d err=%v", n2, err)
	}
	if aid1b, _ := db.AccountForAgent(ctx, "a1", "workspace-res"); aid1b != aid1 {
		t.Fatalf("account changed on rerun: %q -> %q", aid1, aid1b)
	}
	res2, _ := db.ListAccountResources(ctx, aid1)
	if len(res2) != 2 {
		t.Fatalf("resources duplicated: %+v", res2)
	}
}

func TestNewAccountIDUniqueAndOpaque(t *testing.T) {
	seen := map[string]bool{}
	for i := 0; i < 100; i++ {
		id := newAccountID()
		if len(id) < 10 || seen[id] {
			t.Fatalf("bad account id %q", id)
		}
		seen[id] = true
	}
}

var _ = arp.Version
