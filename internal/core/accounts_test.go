package core

import (
	"context"
	"testing"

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
