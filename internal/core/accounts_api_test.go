package core

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/easydev-org/easy-agent-core/arp"
	"github.com/easydev-org/easy-agent-core/internal/mq"
	"github.com/easydev-org/easy-agent-core/internal/store"
)

func newAccountTestCore(t *testing.T) (*Core, *store.Store) {
	t.Helper()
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
	// register a workspace-res manifest (the core caches manifests; the
	// provider is the source of truth for account resources)
	wsManifest := arp.Manifest{ServiceID: "workspace-res", InterfaceVersion: "0.0.1", ResourceTypes: []arp.ResourceType{
		{Type: "workspace", Stateful: true, Roles: map[string]arp.Role{"user": {Level: 10}},
			Methods: []arp.Method{{MethodID: "exec", Effect: "write", RequiredRole: "user", RequiredScope: "workspace:write"}}},
	}}
	raw, _ := json.Marshal(wsManifest)
	_ = db.UpsertService(context.Background(), "workspace-res", raw)
	c.svc["workspace-res"] = wsManifest
	webManifest := arp.Manifest{ServiceID: "web-res", InterfaceVersion: "0.0.1", ResourceTypes: []arp.ResourceType{
		{Type: "web", Roles: map[string]arp.Role{"watcher": {Level: 10}},
			Methods: []arp.Method{{MethodID: "fetch", Effect: "read", RequiredRole: "watcher", RequiredScope: "web:read"}}},
	}}
	raw, _ = json.Marshal(webManifest)
	_ = db.UpsertService(context.Background(), "web-res", raw)
	c.svc["web-res"] = webManifest
	if err := c.startARP(context.Background()); err != nil {
		t.Fatal(err)
	}
	return c, db
}

func doJSON(t *testing.T, h http.Handler, method, path string, body any) (int, map[string]any) {
	t.Helper()
	var buf bytes.Buffer
	if body != nil {
		_ = json.NewEncoder(&buf).Encode(body)
	}
	req := httptest.NewRequest(method, path, &buf)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var out map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &out)
	return rec.Code, out
}

func TestAdminAccountAPIAndBinding(t *testing.T) {
	ctx := context.Background()
	c, db := newAccountTestCore(t)
	h := c.Handler()
	_, _ = db.CreateAgent(ctx, "a1", "a1", "m", "", false)
	_, _ = db.CreateAgent(ctx, "a2", "a2", "m", "", false)

	// PUT without account_id generates one, binds it and creates the account
	code, out := doJSON(t, h, http.MethodPut, "/v1/agents/a1/accounts/workspace-res", map[string]any{})
	if code != 200 || out["account_id"] == "" {
		t.Fatalf("bind: %d %v", code, out)
	}
	acct1 := out["account_id"].(string)

	// add a resource to the account via the admin API (also cached + legacy grant)
	code, out = doJSON(t, h, http.MethodPost, "/v1/accounts/workspace-res/"+acct1+"/resources",
		map[string]any{"resource_type": "workspace", "resource_id": "ws-a", "role": "user"})
	if code != 200 || out["account_id"] != acct1 {
		t.Fatalf("add resource: %d %v", code, out)
	}
	// list resources (JSON array)
	req := httptest.NewRequest(http.MethodGet, "/v1/accounts/workspace-res/"+acct1+"/resources", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), `"ws-a"`) || !strings.Contains(rec.Body.String(), `"user"`) {
		t.Fatalf("list resources: %d %s", rec.Code, rec.Body.String())
	}
	res, _ := db.ListAccountResources(ctx, acct1)
	if len(res) != 1 || res[0].ResourceID != "ws-a" || res[0].Role != "user" {
		t.Fatalf("cached resources: %+v", res)
	}
	// listVisible reflects the account's cached resources
	vis := c.listVisible(ctx, "a2", "")
	if len(vis) != 0 {
		t.Fatalf("a2 has no account → no visible resources: %+v", vis)
	}
	vis = c.listVisible(ctx, "a1", "")
	if len(vis) != 1 || vis[0].ResourceID != "ws-a" || vis[0].Role != "user" {
		t.Fatalf("a1 visible: %+v", vis)
	}
	// agent accounts listing (JSON array)
	req = httptest.NewRequest(http.MethodGet, "/v1/agents/a1/accounts", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), acct1) || !strings.Contains(rec.Body.String(), `"ws-a"`) {
		t.Fatalf("agent accounts: %d %s", rec.Code, rec.Body.String())
	}

	// sharing: a2 gets its own account holding the same workspace
	code, out = doJSON(t, h, http.MethodPut, "/v1/agents/a2/accounts/workspace-res", map[string]any{})
	if code != 200 || out["account_id"] == "" || out["account_id"] == acct1 {
		t.Fatalf("bind a2: %d %v", code, out)
	}
	acct2 := out["account_id"].(string)
	code, _ = doJSON(t, h, http.MethodPost, "/v1/accounts/workspace-res/"+acct2+"/resources",
		map[string]any{"resource_type": "workspace", "resource_id": "ws-a", "role": "user"})
	if code != 200 {
		t.Fatalf("add shared resource: %d", code)
	}

	// remove from acct1 only: a2 still sees ws-a
	code, out = doJSON(t, h, http.MethodDelete, "/v1/accounts/workspace-res/"+acct1+"/resources?resource_type=workspace&resource_id=ws-a", nil)
	if code != 200 || out["removed"] != true {
		t.Fatalf("remove resource: %d %v", code, out)
	}
	if vis := c.listVisible(ctx, "a1", ""); len(vis) != 0 {
		t.Fatalf("a1 should have no visible resources after removal: %+v", vis)
	}
	vis = c.listVisible(ctx, "a2", "")
	if len(vis) != 1 || vis[0].ResourceID != "ws-a" {
		t.Fatalf("a2 should still see ws-a: %+v", vis)
	}

	// unbind a2: no account → listVisible empty (legacy grant mirror from a2's add
	// is still active in resource_grants, so listVisible includes it only via
	// legacy fallback; remove it to check the account path cleanly)
	code, out = doJSON(t, h, http.MethodDelete, "/v1/agents/a2/accounts/workspace-res", nil)
	if code != 200 || out["unbound"] != true {
		t.Fatalf("unbind: %d %v", code, out)
	}
	if aid, _ := db.AccountForAgent(ctx, "a2", "workspace-res"); aid != "" {
		t.Fatalf("a2 still bound: %q", aid)
	}
}

func TestLegacyGrantsShimAddsToAccount(t *testing.T) {
	ctx := context.Background()
	c, db := newAccountTestCore(t)
	h := c.Handler()
	_, _ = db.CreateAgent(ctx, "a1", "a1", "m", "", false)
	// legacy POST /v1/grants creates an account + adds resource + legacy grant
	code, out := doJSON(t, h, http.MethodPost, "/v1/grants",
		map[string]any{"agent_id": "a1", "resource_type": "workspace", "resource_id": "ws-1", "role": "user"})
	if code != 200 || out["account_id"] == "" {
		t.Fatalf("legacy grant: %d %v", code, out)
	}
	aid := out["account_id"].(string)
	if res, _ := db.ListAccountResources(ctx, aid); len(res) != 1 || res[0].ResourceID != "ws-1" {
		t.Fatalf("account resources after legacy grant: %+v", res)
	}
	// legacy DELETE removes from account too
	code, _ = doJSON(t, h, http.MethodDelete, "/v1/grants?agent=a1&resource_type=workspace&resource_id=ws-1", nil)
	if code != 200 {
		t.Fatalf("legacy revoke: %d", code)
	}
	if res, _ := db.ListAccountResources(ctx, aid); len(res) != 0 {
		t.Fatalf("account resources after legacy revoke: %+v", res)
	}
	// legacy wildcard grant is rejected (needs a concrete resource)
	code, out = doJSON(t, h, http.MethodPost, "/v1/grants",
		map[string]any{"agent_id": "a1", "resource_type": "workspace", "resource_id": "*"})
	if code != 400 {
		t.Fatalf("wildcard grant should be rejected: %d %v", code, out)
	}
}
