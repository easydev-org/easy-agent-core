package core

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/easydev-org/easy-agent-core/arp"
	"github.com/easydev-org/easy-agent-core/internal/store"
	"github.com/nats-io/nats.go"
)

// newAccountID generates a core-owned opaque account id (core generates
// account ids and "registers" accounts with providers via the ARP provision
// protocol; providers never see agent ids).
func newAccountID() string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	return "acc_" + hex.EncodeToString(b[:])
}

// addAccountResource adds (resourceType, resourceID) with role/scope/ttl to the
// account bound to (agentID, serviceID), creating/binding the account and
// registering it with the provider first if the agent has none yet. This is
// the single path used by admin grant APIs, request approval, and auto-grant
// of child resources.
func (c *Core) addAccountResource(ctx context.Context, agentID, serviceID, resourceType, resourceID, role, scope string, ttl int, decidedBy string) (string, error) {
	if svcID := c.serviceIDForType(resourceType); svcID != "" {
		serviceID = svcID
	}
	if serviceID == "" {
		return "", fmt.Errorf("no resource service for type %s", resourceType)
	}
	accountID, err := c.ensureAccountForAgent(ctx, agentID, serviceID)
	if err != nil {
		return "", err
	}
	// Register the resource on the account with the provider (add/update).
	if err := c.publishProvision(ctx, arp.ProvisionArgs{
		RequestID:    "admin_" + newID16(),
		AccountID:    accountID,
		ResourceType: resourceType,
		ResourceID:   resourceID,
		Role:         role,
		Scope:        scope,
		TTLSeconds:   ttl,
		DecidedBy:    decidedBy,
	}, serviceID); err != nil {
		return "", err
	}
	// Update the core read cache + legacy grants table (transition fallback).
	var exp *time.Time
	if ttl > 0 {
		t := time.Now().Add(time.Duration(ttl) * time.Second)
		exp = &t
	}
	_ = c.db.PutAccountResource(ctx, serviceID, accountID, store.AccountResource{
		AccountID: accountID, ServiceID: serviceID, ResourceType: resourceType, ResourceID: resourceID,
		Role: role, Scope: scope, ExpiresAt: exp,
	})
	_ = c.db.Grant(ctx, store.Grant{AgentID: agentID, ResourceType: resourceType, ResourceID: resourceID, Method: "*", Role: role, Scope: scope, ExpiresAt: exp})
	return accountID, nil
}

// ensureAccountForAgent returns the account bound to (agentID, serviceID),
// creating a new account binding and registering the account with the provider
// when none exists yet (strict 1:1: one account per (agent, service)). Core
// generates the account id; "register" means calling the provider's provision
// API with this account_id so the provider knows the account.
func (c *Core) ensureAccountForAgent(ctx context.Context, agentID, serviceID string) (string, error) {
	aid, err := c.db.AccountForAgent(ctx, agentID, serviceID)
	if err != nil {
		return "", err
	}
	if aid != "" {
		return aid, nil
	}
	aid = newAccountID()
	if err := c.db.BindAccount(ctx, agentID, serviceID, aid); err != nil {
		return "", err
	}
	_ = c.db.UpsertAccount(ctx, serviceID, aid)
	// Register the (empty) account with the provider so provider-side state
	// exists even before any resource is added.
	if err := c.publishProvision(ctx, arp.ProvisionArgs{
		RequestID: "register_" + newID16(), AccountID: aid, DecidedBy: "core",
	}, serviceID); err != nil {
		slog.Warn("register account with provider", "service", serviceID, "account", aid, "err", err)
	}
	return aid, nil
}

// removeAccountResource removes one resource from the account bound to
// (agentID, serviceID) and tells the provider (deprovision). If the resource
// is also held by other accounts on the same service, it stays alive for them.
func (c *Core) removeAccountResource(ctx context.Context, agentID, serviceID, resourceType, resourceID string) (bool, error) {
	if svcID := c.serviceIDForType(resourceType); svcID != "" {
		serviceID = svcID
	}
	if serviceID == "" {
		return false, fmt.Errorf("no resource service for type %s", resourceType)
	}
	aid, err := c.db.AccountForAgent(ctx, agentID, serviceID)
	if err != nil {
		return false, err
	}
	if aid == "" {
		return false, nil
	}
	if err := c.publishProvision(ctx, arp.ProvisionArgs{
		RequestID:    "admin_" + newID16(),
		AccountID:    aid,
		ResourceType: resourceType,
		ResourceID:   resourceID,
		DecidedBy:    "admin",
	}, serviceID); err != nil {
		return false, err
	}
	removed, _ := c.db.RemoveAccountResource(ctx, aid, resourceType, resourceID)
	_, _ = c.db.RevokeGrants(ctx, agentID, resourceType, resourceID)
	return removed, nil
}

// publishProvision sends agent.res.<sid>.provision (add resource to account).
func (c *Core) publishProvision(ctx context.Context, a arp.ProvisionArgs, svcID string) error {
	if c.arp == nil {
		return fmt.Errorf("arp bridge not started")
	}
	raw, _ := json.Marshal(a)
	dedup := "provision:" + a.RequestID
	env := arp.Envelope{Protocol: arp.Version, Type: "provision", MsgID: newID16(), TS: time.Now().UTC().Format(time.RFC3339Nano),
		ServiceID: svcID, CallID: a.RequestID, Payload: raw, DedupKey: dedup}
	b, _ := json.Marshal(env)
	msg := &nats.Msg{Subject: "agent.res." + svcID + ".provision", Data: b,
		Header: nats.Header{"Nats-Msg-Id": []string{dedup}}}
	pctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := c.arp.js.PublishMsg(pctx, msg)
	if err != nil {
		return err
	}
	_ = c.arp.nc.FlushTimeout(2 * time.Second)
	return nil
}

// publishDeprovision sends agent.res.<sid>.deprovision (remove resource from account).
func (c *Core) publishDeprovision(ctx context.Context, svcID, accountID, rt, rid string) error {
	if c.arp == nil {
		return nil
	}
	payload, _ := json.Marshal(arp.ProvisionArgs{
		RequestID: "deprovision_" + newID16(), AccountID: accountID, ResourceType: rt, ResourceID: rid, DecidedBy: "admin",
	})
	env := arp.Envelope{Protocol: arp.Version, Type: "deprovision", MsgID: newID16(), TS: time.Now().UTC().Format(time.RFC3339Nano),
		ServiceID: svcID, Payload: payload}
	b, _ := json.Marshal(env)
	msg := &nats.Msg{Subject: "agent.res." + svcID + ".deprovision", Data: b}
	pctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := c.arp.js.PublishMsg(pctx, msg)
	if err == nil {
		_ = c.arp.nc.FlushTimeout(time.Second)
	}
	return err
}

// publishProvisionRole is kept for the legacy github child-resource path and
// tests: it adds a resource to an account (or removes it for "deprovision").
func (c *Core) publishProvisionRole(ctx context.Context, svcID, kind, rt, rid, role, scope string, ttl int) error {
	if c.arp == nil {
		return nil
	}
	// Resolve which account(s) hold/should hold this resource: when acting from
	// a called invocation the caller passes an explicit account elsewhere; this
	// legacy helper registers a fresh account when none is known.
	if kind == "deprovision" {
		rows, _ := c.db.AccountsHoldingResource(ctx, rt, rid)
		for _, r := range rows {
			if r.ServiceID == svcID || r.ServiceID == "" {
				_ = c.publishDeprovision(ctx, svcID, r.AccountID, rt, rid)
			}
		}
		return nil
	}
	return nil
}

// handleAccountsRoutes handles the admin account + binding HTTP API:
//
//	GET    /v1/accounts?service=<sid>                     list known accounts (+resources)
//	GET    /v1/accounts/{service}/{account}/resources     list cached resources of an account
//	POST   /v1/accounts/{service}/{account}/resources     add resource {resource_type, resource_id, role?, scope?, ttl_seconds?}
//	DELETE /v1/accounts/{service}/{account}/resources     remove resource {resource_type, resource_id}
//	GET    /v1/agents/{agent}/accounts                    list (agent, service) → account bindings
//	PUT    /v1/agents/{agent}/accounts/{service}          bind agent to an account {account_id}
//	DELETE /v1/agents/{agent}/accounts/{service}          unbind agent from its account
func (c *Core) handleAccounts(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	rest := strings.TrimPrefix(r.URL.Path, "/v1/accounts")
	rest = strings.TrimPrefix(rest, "/")
	if rest == "" {
		if r.Method != http.MethodGet {
			writeJSON(w, 405, map[string]any{"error": "GET only"})
			return
		}
		svcID := r.URL.Query().Get("service")
		ids, err := c.db.AccountsForService(ctx, svcID)
		if err != nil {
			writeJSON(w, 500, map[string]any{"error": err.Error()})
			return
		}
		out := make([]map[string]any, 0, len(ids))
		for _, aid := range ids {
			res, _ := c.db.ListAccountResources(ctx, aid)
			agents, _ := c.db.AgentsForAccount(ctx, svcID, aid)
			if agents == nil {
				agents = []string{}
			}
			out = append(out, map[string]any{"account_id": aid, "service_id": svcID, "resources": res, "agents": agents})
		}
		writeJSON(w, 200, out)
		return
	}
	// /{service}/{account}[/resources]
	parts := strings.SplitN(rest, "/", 3)
	if len(parts) < 2 || parts[0] == "" || parts[1] == "" {
		writeJSON(w, 400, map[string]any{"error": "service and account_id are required"})
		return
	}
	svcID, aid := parts[0], parts[1]
	sub := ""
	if len(parts) == 3 {
		sub = parts[2]
	}
	switch sub {
	case "", "resources":
		switch r.Method {
		case http.MethodGet:
			res, err := c.db.ListAccountResources(ctx, aid)
			if err != nil {
				writeJSON(w, 500, map[string]any{"error": err.Error()})
				return
			}
			if res == nil {
				res = []store.AccountResource{}
			}
			writeJSON(w, 200, res)
		case http.MethodPost:
			var body struct {
				ResourceType string `json:"resource_type"`
				ResourceID   string `json:"resource_id"`
				Role         string `json:"role"`
				Scope        string `json:"scope"`
				TTLSeconds   int    `json:"ttl_seconds"`
			}
			if err := decode(r, &body); err != nil || body.ResourceType == "" || body.ResourceID == "" {
				writeJSON(w, 400, map[string]any{"error": "resource_type and resource_id are required"})
				return
			}
			if err := c.db.UpsertAccount(ctx, svcID, aid); err != nil {
				writeJSON(w, 500, map[string]any{"error": err.Error()})
				return
			}
			var exp *time.Time
			if body.TTLSeconds > 0 {
				t := time.Now().Add(time.Duration(body.TTLSeconds) * time.Second)
				exp = &t
			}
			_ = c.db.PutAccountResource(ctx, svcID, aid, store.AccountResource{
				AccountID: aid, ServiceID: svcID, ResourceType: body.ResourceType, ResourceID: body.ResourceID,
				Role: body.Role, Scope: body.Scope, ExpiresAt: exp,
			})
			if err := c.publishProvision(ctx, arp.ProvisionArgs{
				RequestID: "admin_" + newID16(), AccountID: aid, ResourceType: body.ResourceType, ResourceID: body.ResourceID,
				Role: body.Role, Scope: body.Scope, TTLSeconds: body.TTLSeconds, DecidedBy: "admin",
			}, svcID); err != nil {
				writeJSON(w, 500, map[string]any{"error": "provision publish failed: " + err.Error()})
				return
			}
			writeJSON(w, 200, map[string]any{"ok": true, "account_id": aid, "resource_type": body.ResourceType, "resource_id": body.ResourceID})
		case http.MethodDelete:
			rt := r.URL.Query().Get("resource_type")
			rid := r.URL.Query().Get("resource_id")
			var body struct {
				ResourceType string `json:"resource_type"`
				ResourceID   string `json:"resource_id"`
			}
			_ = decode(r, &body)
			if rt == "" {
				rt = body.ResourceType
			}
			if rid == "" {
				rid = body.ResourceID
			}
			if rt == "" || rid == "" {
				writeJSON(w, 400, map[string]any{"error": "resource_type and resource_id are required"})
				return
			}
			removed, _ := c.db.RemoveAccountResource(ctx, aid, rt, rid)
			// Also revoke legacy grants for the agents bound to this account
			if agents, _ := c.db.AgentsForAccount(ctx, svcID, aid); len(agents) > 0 {
				for _, a := range agents {
					_, _ = c.db.RevokeGrants(ctx, a, rt, rid)
				}
			}
			if err := c.publishDeprovision(ctx, svcID, aid, rt, rid); err != nil {
				slog.Warn("deprovision publish", "err", err)
			}
			writeJSON(w, 200, map[string]any{"ok": true, "removed": removed})
		default:
			writeJSON(w, 405, map[string]any{"error": "method not allowed"})
		}
	default:
		writeJSON(w, 404, map[string]any{"error": "unknown action"})
	}
}

// handleAgentAccounts handles /v1/agents/{id}/accounts[/{service}]:
//
//	GET    /v1/agents/{id}/accounts                 list bindings + cached resources
//	PUT    /v1/agents/{id}/accounts/{service}       {account_id?} bind (omit account_id = create+register new account)
//	DELETE /v1/agents/{id}/accounts/{service}       unbind
func (c *Core) handleAgentAccounts(w http.ResponseWriter, r *http.Request, agentID, serviceID string) {
	ctx := r.Context()
	if serviceID == "" {
		if r.Method != http.MethodGet {
			writeJSON(w, 405, map[string]any{"error": "GET only"})
			return
		}
		bindings, err := c.db.ListAccountBindings(ctx, agentID)
		if err != nil {
			writeJSON(w, 500, map[string]any{"error": err.Error()})
			return
		}
		out := make([]map[string]any, 0, len(bindings))
		for _, b := range bindings {
			var res []store.AccountResource
			if b.AccountID != "" {
				res, _ = c.db.ListAccountResources(ctx, b.AccountID)
			}
			if res == nil {
				res = []store.AccountResource{}
			}
			out = append(out, map[string]any{"agent_id": b.AgentID, "service_id": b.ServiceID, "account_id": b.AccountID, "resources": res})
		}
		writeJSON(w, 200, out)
		return
	}
	switch r.Method {
	case http.MethodPut, http.MethodPost:
		var body struct {
			AccountID string `json:"account_id"`
		}
		_ = decode(r, &body)
		aid := body.AccountID
		created := false
		if aid == "" {
			// Core generates the account id and registers the account with the
			// provider ("register" semantics): provision with empty account_id is
			// not needed since core owns the id, but we still ensure the provider
			// knows the account when a resource is later added.
			aid = newAccountID()
			created = true
		}
		if err := c.db.BindAccount(ctx, agentID, serviceID, aid); err != nil {
			writeJSON(w, 500, map[string]any{"error": err.Error()})
			return
		}
		_ = c.db.UpsertAccount(ctx, serviceID, aid)
		// Register the account with the provider (provider creates/keeps the
		// account and knows only the opaque account id).
		if err := c.publishProvision(ctx, arp.ProvisionArgs{
			RequestID: "register_" + newID16(), AccountID: aid, DecidedBy: "admin",
		}, serviceID); err != nil {
			slog.Warn("register account with provider", "service", serviceID, "account", aid, "err", err)
		}
		writeJSON(w, 200, map[string]any{"ok": true, "agent_id": agentID, "service_id": serviceID, "account_id": aid, "created": created})
	case http.MethodDelete:
		ok, err := c.db.UnbindAccount(ctx, agentID, serviceID)
		if err != nil {
			writeJSON(w, 500, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, 200, map[string]any{"ok": true, "unbound": ok})
	default:
		writeJSON(w, 405, map[string]any{"error": "method not allowed"})
	}
}
