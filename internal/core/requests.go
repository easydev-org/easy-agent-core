package core

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/easydev-org/easy-agent-core/arp"
	"github.com/easydev-org/easy-agent-core/internal/mq"
	"github.com/easydev-org/easy-agent-core/internal/store"
	"github.com/nats-io/nats.go"
)

// createResourceRequest implements resource(action=request): store a pending
// request and return its id. The admin decides via the HTTP API below.
func (c *Core) createResourceRequest(ctx context.Context, agentID string, args map[string]any) (string, bool, bool) {
	rt, _ := args["resource_type"].(string)
	if rt == "" {
		return "request rejected: resource_type is required", false, false
	}
	rid, _ := args["resource_id"].(string)
	reason, _ := args["reason"].(string)
	scope, _ := args["scope"].(string)
	role, _ := args["role"].(string)
	ttl := intArg(args, "ttl_seconds")
	// resource_type must exist in a known manifest
	c.mu.Lock()
	known := false
	for _, m := range c.svc {
		for _, t := range m.ResourceTypes {
			if t.Type == rt {
				known = true
			}
		}
	}
	c.mu.Unlock()
	if !known {
		return "request rejected: unknown resource_type " + rt + " (use resource(action=list) to see available types)", false, false
	}
	req, created, err := c.db.CreateResourceRequest(ctx, store.ResourceRequest{
		AgentID: agentID, ResourceType: rt, ResourceID: rid, Reason: reason, Scope: scope, Role: role, TTLSeconds: ttl,
	})
	if err != nil {
		return "request failed: " + err.Error(), false, false
	}
	b, _ := json.Marshal(map[string]any{
		"request_id": req.ID, "status": req.Status, "duplicate": !created,
		"note": "sent to the administrator/UI for approval; the decision (approved+provisioned or denied) will arrive as a message",
	})
	return string(b), false, false
}

func intArg(m map[string]any, k string) int {
	switch v := m[k].(type) {
	case float64:
		return int(v)
	case int:
		return v
	case int64:
		return int(v)
	}
	return 0
}

// handleResourceRequests is the frontend/admin HTTP API:
//
//	GET  /v1/resource-requests?status=pending
//	POST /v1/resource-requests/{id}/approve  {resource_id?, role?, scope?, ttl_seconds?, decided_by?}
//	POST /v1/resource-requests/{id}/deny     {reason?, decided_by?}
func (c *Core) handleResourceRequests(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	rest := strings.TrimPrefix(r.URL.Path, "/v1/resource-requests")
	rest = strings.TrimPrefix(rest, "/")
	if rest == "" {
		if r.Method != http.MethodGet {
			writeJSON(w, 405, map[string]any{"error": "GET only"})
			return
		}
		list, err := c.db.ListResourceRequests(ctx, r.URL.Query().Get("status"))
		if err != nil {
			writeJSON(w, 500, map[string]any{"error": err.Error()})
			return
		}
		if list == nil {
			list = []store.ResourceRequest{}
		}
		writeJSON(w, 200, list)
		return
	}
	parts := strings.SplitN(rest, "/", 2)
	id := parts[0]
	action := ""
	if len(parts) == 2 {
		action = parts[1]
	}
	if r.Method != http.MethodPost {
		writeJSON(w, 405, map[string]any{"error": "POST only"})
		return
	}
	req, err := c.db.GetResourceRequest(ctx, id)
	if err == store.ErrNotFound {
		writeJSON(w, 404, map[string]any{"error": "request not found"})
		return
	}
	if err != nil {
		writeJSON(w, 500, map[string]any{"error": err.Error()})
		return
	}
	if req.Status != "pending" {
		writeJSON(w, 409, map[string]any{"error": "request already decided", "status": req.Status, "request": req})
		return
	}
	var body struct {
		ResourceID string `json:"resource_id"`
		Role       string `json:"role"`
		Scope      string `json:"scope"`
		TTLSeconds int    `json:"ttl_seconds"`
		DecidedBy  string `json:"decided_by"`
		Reason     string `json:"reason"`
	}
	_ = decode(r, &body)
	if body.DecidedBy == "" {
		body.DecidedBy = "admin"
	}
	switch action {
	case "approve":
		rid := body.ResourceID
		if rid == "" {
			rid = req.ResourceID
		}
		if rid == "" {
			writeJSON(w, 400, map[string]any{"error": "resource_id is required to approve (the agent may leave it empty)"})
			return
		}
		role := body.Role
		if role == "" {
			role = req.Role
		}
		scope := body.Scope
		if scope == "" {
			scope = req.Scope
		}
		ttl := body.TTLSeconds
		if ttl == 0 {
			ttl = req.TTLSeconds
		}
		var exp *time.Time
		if ttl > 0 {
			t := time.Now().Add(time.Duration(ttl) * time.Second)
			exp = &t
		}
		if err := c.db.Grant(ctx, store.Grant{AgentID: req.AgentID, ResourceType: req.ResourceType, ResourceID: rid,
			Method: "*", Role: role, Scope: scope, ExpiresAt: exp}); err != nil {
			writeJSON(w, 500, map[string]any{"error": err.Error()})
			return
		}
		if err := c.db.SetResourceRequestStatus(ctx, id, "provisioning", body.DecidedBy, "", ""); err != nil {
			writeJSON(w, 500, map[string]any{"error": err.Error()})
			return
		}
		// Ask the provider to register/provision the instance (NATS ARP).
		if err := c.publishProvision(ctx, req, rid, body.DecidedBy, role, scope, ttl); err != nil {
			_ = c.db.SetResourceRequestStatus(ctx, id, "failed", body.DecidedBy, "", err.Error())
			writeJSON(w, 500, map[string]any{"error": "provision publish failed: " + err.Error()})
			return
		}
		writeJSON(w, 200, map[string]any{"status": "provisioning", "request_id": id, "resource_id": rid})
	case "deny":
		reason := body.Reason
		if reason == "" {
			reason = "denied by administrator"
		}
		_ = c.db.SetResourceRequestStatus(ctx, id, "denied", body.DecidedBy, "", reason)
		bodyMsg, _ := json.Marshal(map[string]any{"request_id": id, "ok": false, "status": "denied",
			"resource_type": req.ResourceType, "resource_id": req.ResourceID,
			"error": map[string]any{"code": "forbidden", "message": reason, "details": map[string]any{"denied_by": "platform", "reason": reason}}})
		_ = c.q.Publish(ctx, mq.Message{AgentID: req.AgentID, Source: "system", Kind: "request_result", Body: bodyMsg})
		writeJSON(w, 200, map[string]any{"status": "denied", "request_id": id})
	default:
		writeJSON(w, 404, map[string]any{"error": "unknown action"})
	}
}

// publishProvision sends agent.res.<sid>.provision with the provision payload.
func (c *Core) publishProvision(ctx context.Context, req store.ResourceRequest, resourceID, decidedBy, role, scope string, ttl int) error {
	if c.arp == nil {
		return fmt.Errorf("arp bridge not started")
	}
	svcID := c.serviceIDForType(req.ResourceType)
	if svcID == "" {
		return fmt.Errorf("no resource service for type %s", req.ResourceType)
	}
	payload, _ := json.Marshal(map[string]any{
		"op": "provision", "request_id": req.ID, "resource_type": req.ResourceType, "resource_id": resourceID,
		"role": role, "scope": scope, "ttl_seconds": ttl,
		"requested_by": req.AgentID, "decided_by": decidedBy,
	})
	env := arp.Envelope{Protocol: arp.Version, Type: "provision", MsgID: newID16(), TS: time.Now().UTC().Format(time.RFC3339Nano),
		ServiceID: svcID, CallID: req.ID, Payload: payload, DedupKey: "provision:" + req.ID}
	b, _ := json.Marshal(env)
	msg := &nats.Msg{Subject: "agent.res." + svcID + ".provision", Data: b,
		Header: nats.Header{"Nats-Msg-Id": []string{env.DedupKey}}}
	pctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := c.arp.js.PublishMsg(pctx, msg)
	if err != nil {
		return err
	}
	_ = c.arp.nc.FlushTimeout(2 * time.Second)
	return nil
}

func (c *Core) serviceIDForType(rt string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	for id, m := range c.svc {
		for _, t := range m.ResourceTypes {
			if t.Type == rt {
				return id
			}
		}
	}
	return ""
}

// publishProvisionRole tells a provider the role (or deprovision) for a
// resource_id. No agent identity is included.
func (c *Core) publishProvisionRole(ctx context.Context, svcID, kind, rt, rid, role, scope string, ttl int) error {
	if c.arp == nil {
		return nil
	}
	payload, _ := json.Marshal(map[string]any{
		"op": kind, "resource_type": rt, "resource_id": rid, "role": role, "scope": scope, "ttl_seconds": ttl,
	})
	env := arp.Envelope{Protocol: arp.Version, Type: kind, MsgID: newID16(), TS: time.Now().UTC().Format(time.RFC3339Nano),
		ServiceID: svcID, Payload: payload}
	b, _ := json.Marshal(env)
	msg := &nats.Msg{Subject: "agent.res." + svcID + "." + kind, Data: b}
	pctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := c.arp.js.PublishMsg(pctx, msg)
	if err == nil {
		_ = c.arp.nc.FlushTimeout(time.Second)
	}
	return err
}

// handleProvisionResult updates the request/grant and notifies the agent.
func (b *arpBridge) handleProvisionResult(data []byte) {
	var env arp.Envelope
	if json.Unmarshal(data, &env) != nil {
		return
	}
	var p struct {
		RequestID    string          `json:"request_id"`
		ResourceType string          `json:"resource_type"`
		ResourceID   string          `json:"resource_id"`
		OK           bool            `json:"ok"`
		Details      json.RawMessage `json:"details,omitempty"`
		Error        *arp.Error      `json:"error,omitempty"`
	}
	if json.Unmarshal(env.Payload, &p) != nil || p.RequestID == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	req, err := b.core.db.GetResourceRequest(ctx, p.RequestID)
	if err != nil {
		slog.Warn("provision_result for unknown request", "id", p.RequestID)
		return
	}
	if req.Status != "provisioning" && req.Status != "approved" {
		return // duplicate / already terminal
	}
	if p.ResourceID == "" {
		p.ResourceID = req.ResourceID
	}
	if p.OK {
		_ = b.core.db.SetResourceRequestStatus(ctx, req.ID, "active", "", string(p.Details), "")
		body, _ := json.Marshal(map[string]any{"request_id": req.ID, "ok": true, "status": "active",
			"resource_type": req.ResourceType, "resource_id": p.ResourceID,
			"message": "resource approved and provisioned; you can now invoke it"})
		_ = b.core.q.Publish(ctx, mq.Message{AgentID: req.AgentID, Source: "system", Kind: "request_result", Body: body,
			DedupKey: "reqresult:" + req.ID})
		return
	}
	// provisioning failed: revoke grant and tell the agent
	_, _ = b.core.db.RevokeGrants(ctx, req.AgentID, req.ResourceType, p.ResourceID)
	msg := "provisioning failed"
	if p.Error != nil {
		msg = p.Error.Code + ": " + p.Error.Message
	}
	_ = b.core.db.SetResourceRequestStatus(ctx, req.ID, "failed", "", "", msg)
	errObj := p.Error
	if errObj == nil {
		errObj = &arp.Error{Code: arp.ErrUnavailable, Message: msg}
	}
	body, _ := json.Marshal(map[string]any{"request_id": req.ID, "ok": false, "status": "failed",
		"resource_type": req.ResourceType, "resource_id": p.ResourceID, "error": errObj})
	_ = b.core.q.Publish(ctx, mq.Message{AgentID: req.AgentID, Source: "system", Kind: "request_result", Body: body,
		DedupKey: "reqresult:" + req.ID})
}
