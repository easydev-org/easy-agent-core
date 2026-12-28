package core

import (
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/easydev-org/easy-agent-core/arp"
	"github.com/easydev-org/easy-agent-core/internal/mq"
	"github.com/easydev-org/easy-agent-core/internal/store"
)

// Handler returns the HTTP API of the core.
func (c *Core) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 200, map[string]any{"ok": true, "replica": c.cfg.ReplicaID})
	})
	mux.HandleFunc("/v1/agents", c.handleAgents)
	mux.HandleFunc("/v1/agents/", c.handleAgent)
	mux.HandleFunc("/v1/grants", c.handleGrants)
	mux.HandleFunc("/v1/accounts", c.handleAccounts)
	mux.HandleFunc("/v1/accounts/", c.handleAccounts)
	mux.HandleFunc("/v1/services", c.handleServices)
	mux.HandleFunc("/internal/register", c.handleRegister)
	mux.HandleFunc("/v1/resource-requests", c.handleResourceRequests)
	mux.HandleFunc("/v1/resource-requests/", c.handleResourceRequests)
	mux.HandleFunc("/v1/invocations/", c.handleInvocation)
	mux.HandleFunc("/v1/watchers", c.handleWatchers)
	mux.HandleFunc("/v1/watchers/", c.handleWatchers)
	mux.HandleFunc("/v1/sidetalks", c.handleSidetalk)
	mux.HandleFunc("/v1/sidetalks/", c.handleSidetalk)
	if dir := os.Getenv("WEBUI_DIR"); dir != "" {
		fs := http.FileServer(http.Dir(dir))
		mux.HandleFunc("/webui/", func(w http.ResponseWriter, r *http.Request) {
			http.StripPrefix("/webui/", fs).ServeHTTP(w, r)
		})
		// optional root redirect for convenience
		mux.HandleFunc("/webui", func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "/webui/", http.StatusFound)
		})
	}
	if c.files != nil {
		mux.HandleFunc("/v1/files", c.files.handleUpload)
		mux.HandleFunc("/v1/files/", c.files.handleMeta)
		mux.HandleFunc("/files/", c.files.handleContent)
	}
	return mux
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func decode(r *http.Request, v any) error {
	defer r.Body.Close()
	return json.NewDecoder(r.Body).Decode(v)
}

func (c *Core) handleRegister(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, 405, map[string]any{"error": "POST only"})
		return
	}
	var m arp.Manifest
	if err := decode(r, &m); err != nil || m.ServiceID == "" {
		writeJSON(w, 400, map[string]any{"error": "invalid manifest"})
		return
	}
	raw, _ := json.Marshal(m)
	if err := c.db.UpsertService(r.Context(), m.ServiceID, raw); err != nil {
		writeJSON(w, 500, map[string]any{"error": err.Error()})
		return
	}
	c.mu.Lock()
	c.svc[m.ServiceID] = m
	c.mu.Unlock()
	writeJSON(w, 200, map[string]any{"ok": true})
}

func (c *Core) handleServices(w http.ResponseWriter, r *http.Request) {
	c.mu.Lock()
	out := make([]arp.Manifest, 0, len(c.svc))
	for _, m := range c.svc {
		out = append(out, m)
	}
	c.mu.Unlock()
	writeJSON(w, 200, out)
}

func (c *Core) handleAgents(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	switch r.Method {
	case http.MethodGet:
		rows, err := c.db.AllAgents(ctx)
		if err != nil {
			writeJSON(w, 500, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, 200, rows)
	case http.MethodPost:
		var req struct {
			ID           string `json:"id"`
			Name         string `json:"name"`
			Model        string `json:"model"`
			SystemPrompt string `json:"system_prompt"`
			Online       bool   `json:"online"`
			ContextLimit int    `json:"context_limit"`
			Language     string `json:"language"`
		}
		if err := decode(r, &req); err != nil || req.ID == "" {
			writeJSON(w, 400, map[string]any{"error": "id is required"})
			return
		}
		if req.Model == "" {
			req.Model = c.cfg.Model
		}
		a, err := c.db.CreateAgent(ctx, req.ID, req.Name, req.Model, req.SystemPrompt, req.Online)
		if err != nil {
			writeJSON(w, 500, map[string]any{"error": err.Error()})
			return
		}
		if req.ContextLimit > 0 {
			_ = c.db.SetContextLimit(ctx, req.ID, req.ContextLimit)
			a, _ = c.db.GetAgent(ctx, req.ID)
		}
		if req.Language != "" {
			if err := c.db.SetLanguage(ctx, req.ID, normalizeLang(req.Language)); err != nil {
				writeJSON(w, 400, map[string]any{"error": err.Error()})
				return
			}
			a, _ = c.db.GetAgent(ctx, req.ID)
		}
		writeJSON(w, 200, a)
	default:
		writeJSON(w, 405, map[string]any{"error": "method not allowed"})
	}
}

// handleAgent routes /v1/agents/{id}[/action].
func (c *Core) handleAgent(w http.ResponseWriter, r *http.Request) {
	rest := strings.TrimPrefix(r.URL.Path, "/v1/agents/")
	parts := strings.SplitN(rest, "/", 3)
	id := parts[0]
	if id == "" {
		writeJSON(w, 400, map[string]any{"error": "missing id"})
		return
	}
	action := ""
	if len(parts) >= 2 {
		action = parts[1]
		if action == "accounts" {
			// /v1/agents/{id}/accounts[/{service}]
			svc := ""
			if len(parts) == 3 {
				svc = parts[2]
			}
			c.handleAgentAccounts(w, r, id, svc)
			return
		}
		if len(parts) == 3 {
			// Keep full action for routes that take a sub-path (none currently
			// besides accounts): fall back to combined action.
			action = parts[1] + "/" + parts[2]
		}
	}
	ctx := r.Context()
	switch action {
	case "":
		if r.Method == http.MethodDelete {
			if err := c.db.DeleteAgent(ctx, id); err != nil {
				writeJSON(w, 500, map[string]any{"error": err.Error()})
				return
			}
			writeJSON(w, 200, map[string]any{"ok": true})
			return
		}
		a, err := c.db.GetAgent(ctx, id)
		if errors.Is(err, store.ErrNotFound) {
			writeJSON(w, 404, map[string]any{"error": "not found"})
			return
		}
		if err != nil {
			writeJSON(w, 500, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, 200, a)
	case "usage":
		in, out, _ := c.db.Usage(ctx, id)
		writeJSON(w, 200, map[string]any{"input_tokens": in, "output_tokens": out})
	case "watchers":
		switch r.Method {
		case http.MethodGet:
			ws, err := c.db.ListWatchers(ctx, id, "")
			if err != nil {
				writeJSON(w, 500, map[string]any{"error": err.Error()})
				return
			}
			writeJSON(w, 200, ws)
		case http.MethodPost:
			var req struct {
				Goal        string `json:"goal"`
				MaxRechecks int    `json:"max_rechecks"`
				Status      string `json:"status"`
			}
			if err := decode(r, &req); err != nil || strings.TrimSpace(req.Goal) == "" {
				writeJSON(w, 400, map[string]any{"error": "goal is required"})
				return
			}
			if _, err := c.db.GetAgent(ctx, id); err != nil {
				writeJSON(w, 404, map[string]any{"error": "agent not found"})
				return
			}
			w2, err := c.db.CreateWatcher(ctx, store.Watcher{AgentID: id, Goal: req.Goal, MaxRechecks: req.MaxRechecks, Status: req.Status})
			if err != nil {
				writeJSON(w, 500, map[string]any{"error": err.Error()})
				return
			}
			writeJSON(w, 200, w2)
		default:
			writeJSON(w, 405, map[string]any{"error": "method not allowed"})
		}
	case "language":
		// PATCH/POST /v1/agents/{id}/language {language: "zh"|"en"} — switch the
		// agent's working language (also switches core-generated messages).
		var req struct {
			Language string `json:"language"`
		}
		if err := decode(r, &req); err != nil || req.Language == "" {
			writeJSON(w, 400, map[string]any{"error": "language is required"})
			return
		}
		if err := c.db.SetLanguage(ctx, id, normalizeLang(req.Language)); err != nil {
			writeJSON(w, 400, map[string]any{"error": err.Error()})
			return
		}
		a, _ := c.db.GetAgent(ctx, id)
		writeJSON(w, 200, a)
	case "online", "offline":
		online := action == "online"
		if err := c.db.SetOnline(ctx, id, online); err != nil {
			writeJSON(w, 500, map[string]any{"error": err.Error()})
			return
		}
		if online {
			// Wake via NATS: pending inbox messages are drained in one batch.
			_ = c.q.Wake(ctx, id)
		}
		a, _ := c.db.GetAgent(ctx, id)
		writeJSON(w, 200, a)
	case "messages":
		msgs, err := c.db.Messages(ctx, id, 0)
		if err != nil {
			writeJSON(w, 500, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, 200, msgs)
	case "chain":
		// Full visible chain (same as messages, no limit) plus the tip id.
		tip, _ := c.db.AgentTip(ctx, id)
		msgs, err := c.db.Chain(ctx, id, tip, 0, "")
		if err != nil {
			writeJSON(w, 500, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, 200, map[string]any{"tip_id": tip, "messages": msgs})
	case "undo":
		// Withdraw: move the chain tip back to message_id's parent (or the given
		// message_id becomes the tip when before=false). No message is deleted.
		var req struct {
			MessageID string `json:"message_id"`
			At        string `json:"at"` // keep messages up to and including this id (alias for message_id)
		}
		_ = decode(r, &req)
		target := req.MessageID
		if target == "" {
			target = req.At
		}
		tip, err := c.db.AgentTip(ctx, id)
		if err != nil {
			writeJSON(w, 404, map[string]any{"error": "agent not found"})
			return
		}
		newTip := ""
		if target != "" {
			m, err := c.db.GetMessage(ctx, id, target)
			if err != nil {
				writeJSON(w, 500, map[string]any{"error": err.Error()})
				return
			}
			if m == nil {
				writeJSON(w, 404, map[string]any{"error": "message not found"})
				return
			}
			if tip != "" {
				inChain, err := c.db.IsInChain(ctx, id, tip, target)
				if err != nil {
					writeJSON(w, 500, map[string]any{"error": err.Error()})
					return
				}
				if !inChain {
					writeJSON(w, 409, map[string]any{"error": "message not in this agent chain"})
					return
				}
			}
			newTip = m.PrevID
		}
		if err := c.db.SetTip(ctx, id, newTip); err != nil {
			writeJSON(w, 500, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, 200, map[string]any{"ok": true, "tip_id": newTip})
	case "fork":
		// O(1) fork: a new agent sharing this agent's chain at the fork point
		// (messages are never copied). Default fork point = ForkBase(tip) so a
		// pending user prompt is not inherited; message_id forks exactly there.
		var req struct {
			ID           string `json:"id"`
			Name         string `json:"name"`
			Model        string `json:"model"`
			SystemPrompt string `json:"system_prompt"`
			Online       bool   `json:"online"`
			MessageID    string `json:"message_id"`
		}
		if err := decode(r, &req); err != nil || req.ID == "" {
			writeJSON(w, 400, map[string]any{"error": "id is required"})
			return
		}
		parent, err := c.db.GetAgent(ctx, id)
		if err != nil {
			writeJSON(w, 404, map[string]any{"error": "agent not found"})
			return
		}
		tip, err := c.db.AgentTip(ctx, id)
		if err != nil {
			writeJSON(w, 500, map[string]any{"error": err.Error()})
			return
		}
		forkTip := tip
		if req.MessageID != "" {
			m, err := c.db.GetMessage(ctx, id, req.MessageID)
			if err != nil {
				writeJSON(w, 500, map[string]any{"error": err.Error()})
				return
			}
			if m == nil {
				writeJSON(w, 404, map[string]any{"error": "fork message not found"})
				return
			}
			forkTip = req.MessageID
		} else {
			forkTip, err = c.db.ForkBase(ctx, id, tip)
			if err != nil {
				writeJSON(w, 500, map[string]any{"error": err.Error()})
				return
			}
		}
		if req.Model == "" {
			req.Model = parent.Model
		}
		if req.SystemPrompt == "" {
			req.SystemPrompt = parent.SystemPrompt
		}
		a, err := c.db.CreateFork(ctx, req.ID, req.Name, req.Model, req.SystemPrompt, req.Online, parent.ContextLimit, forkTip)
		if err != nil {
			writeJSON(w, 500, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, 200, map[string]any{"agent": a, "tip_id": forkTip, "forked_from": id})
	case "sidetalk":
		// Side-channel question: reuses the agent's chain history, only the
		// report tool, never writes to the agent's chain/state. Async by default
		// (returns the sidetalk record with status=running); pass wait=true to
		// block until it finishes.
		var req struct {
			Question  string `json:"question"`
			Requester string `json:"requester"`
			Wait      bool   `json:"wait"`
		}
		if err := decode(r, &req); err != nil || strings.TrimSpace(req.Question) == "" {
			writeJSON(w, 400, map[string]any{"error": "question is required"})
			return
		}
		st, err := c.StartSidetalk(ctx, id, req.Question, req.Requester)
		if err != nil {
			writeJSON(w, 500, map[string]any{"error": err.Error()})
			return
		}
		if req.Wait {
			if done := c.WaitSidetalk(st.ID); done != nil {
				<-done
				if st2, gerr := c.db.GetSidetalk(ctx, st.ID); gerr == nil {
					writeJSON(w, 200, st2)
					return
				}
			}
		}
		writeJSON(w, 200, st)
	case "sidetalks":
		list, err := c.db.ListSidetalks(ctx, id)
		if err != nil {
			writeJSON(w, 500, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, 200, list)
	case "compact":
		// Manual compaction: fold the older chain into a checkpoint now.
		if ok, err := c.CompactSession(ctx, id, "manual"); err != nil {
			writeJSON(w, 500, map[string]any{"error": err.Error()})
			return
		} else {
			tip, _ := c.db.AgentTip(ctx, id)
			writeJSON(w, 200, map[string]any{"ok": true, "compacted": ok, "tip_id": tip})
		}
	case "inbox":
		n, err := c.q.Pending(ctx, id)
		if err != nil {
			writeJSON(w, 500, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, 200, map[string]any{"pending": n})
	case "send":
		var req struct {
			Text   string `json:"text"`
			Source string `json:"source"`
			Kind   string `json:"kind"`
		}
		if err := decode(r, &req); err != nil || req.Text == "" {
			writeJSON(w, 400, map[string]any{"error": "text is required"})
			return
		}
		if req.Source == "" {
			req.Source = "user"
		}
		if req.Kind == "" {
			req.Kind = "message"
		}
		body, _ := json.Marshal(map[string]any{"text": req.Text})
		if err := c.q.Publish(ctx, mq.Message{AgentID: id, Source: req.Source, Kind: req.Kind, Body: body}); err != nil {
			writeJSON(w, 500, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, 200, map[string]any{"ok": true})
	case "reports":
		reps, err := c.db.Reports(ctx, id)
		if err != nil {
			writeJSON(w, 500, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, 200, reps)
	case "plan":
		p, err := c.db.GetPlan(ctx, id)
		if err != nil {
			writeJSON(w, 500, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, 200, map[string]any{"plan": json.RawMessage(p)})
	case "invocations":
		invs, err := c.db.InvocationsForAgent(ctx, id)
		if err != nil {
			writeJSON(w, 500, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, 200, invs)
	default:
		writeJSON(w, 404, map[string]any{"error": "unknown action"})
	}
}

// handleGrants is the legacy grant API kept as a compatibility shim over the
// account model: POST adds the resource to the agent's account for the service
// (creating/binding the account if needed), DELETE removes it.
func (c *Core) handleGrants(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	switch r.Method {
	case http.MethodGet:
		agent := r.URL.Query().Get("agent")
		gs, err := c.db.ListGrants(ctx, agent)
		if err != nil {
			writeJSON(w, 500, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, 200, gs)
	case http.MethodPost:
		var g store.Grant
		if err := decode(r, &g); err != nil || g.AgentID == "" {
			writeJSON(w, 400, map[string]any{"error": "agent_id is required"})
			return
		}
		if g.ResourceType == "" || g.ResourceType == "*" || g.ResourceID == "" || g.ResourceID == "*" {
			writeJSON(w, 400, map[string]any{"error": "resource_type and resource_id are required (grants are per-resource under the account model)"})
			return
		}
		svcID := c.serviceIDForType(g.ResourceType)
		if svcID == "" {
			writeJSON(w, 400, map[string]any{"error": "no resource service for type " + g.ResourceType})
			return
		}
		ttl := 0
		if g.ExpiresAt != nil {
			ttl = int(time.Until(*g.ExpiresAt).Seconds())
			if ttl < 1 {
				ttl = 1
			}
		}
		aid, err := c.addAccountResource(ctx, g.AgentID, svcID, g.ResourceType, g.ResourceID, g.Role, g.Scope, ttl, "admin")
		if err != nil {
			writeJSON(w, 500, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, 200, map[string]any{"ok": true, "account_id": aid})
	case http.MethodDelete:
		agent := r.URL.Query().Get("agent")
		rt := r.URL.Query().Get("resource_type")
		rid := r.URL.Query().Get("resource_id")
		if agent != "" && rt != "" && rid != "" {
			if svcID := c.serviceIDForType(rt); svcID != "" {
				if _, err := c.removeAccountResource(ctx, agent, svcID, rt, rid); err != nil {
					writeJSON(w, 500, map[string]any{"error": err.Error()})
					return
				}
			}
		}
		n, err := c.db.RevokeGrants(ctx, agent, rt, rid)
		if err != nil {
			writeJSON(w, 500, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, 200, map[string]any{"revoked": n})
	default:
		writeJSON(w, 405, map[string]any{"error": "method not allowed"})
	}
}

var _ = strconv.Itoa
var _ = time.Now

// handleInvocation: GET /v1/invocations/{call_id} -> invocation + UI hint from
// the manifest of the serving resource service (card template/data for iframe).
func (c *Core) handleInvocation(w http.ResponseWriter, r *http.Request) {
	callID := strings.TrimPrefix(r.URL.Path, "/v1/invocations/")
	if callID == "" {
		writeJSON(w, 404, map[string]any{"error": "missing call_id"})
		return
	}
	inv, err := c.db.GetInvocation(r.Context(), callID)
	if err == store.ErrNotFound {
		writeJSON(w, 404, map[string]any{"error": "invocation not found"})
		return
	}
	if err != nil {
		writeJSON(w, 500, map[string]any{"error": err.Error()})
		return
	}
	var card, detail, base, version string
	var height int
	c.mu.Lock()
	if m, ok := c.svc[inv.ServiceID]; ok {
		for _, rt := range m.ResourceTypes {
			if rt.Type != inv.ResourceType {
				continue
			}
			if rt.UI != nil {
				card, detail, base, version, height = rt.UI.Card, rt.UI.Detail, rt.UI.Base, rt.UI.Version, rt.UI.Height
			}
			for _, me := range rt.Methods {
				if me.MethodID == inv.Method && me.UI != nil {
					if me.UI.Card != "" {
						card = me.UI.Card
					}
					if base == "" {
						base = me.UI.Base
					}
					if me.UI.Height > 0 {
						height = me.UI.Height
					}
				}
			}
		}
	}
	c.mu.Unlock()
	writeJSON(w, 200, map[string]any{
		"call_id": inv.CallID, "agent_id": inv.AgentID, "service_id": inv.ServiceID,
		"resource_type": inv.ResourceType, "resource_id": inv.ResourceID, "method": inv.Method,
		"args": json.RawMessage(inv.Args), "status": inv.Status,
		"result": json.RawMessage(inv.Result), "error": json.RawMessage(inv.Error),
		"ui": map[string]any{"card": card, "detail": detail, "base": base, "version": version, "height": height},
	})
}

// handleSidetalk routes /v1/sidetalks/{id}[/cancel].
func (c *Core) handleSidetalk(w http.ResponseWriter, r *http.Request) {
	rest := strings.TrimPrefix(r.URL.Path, "/v1/sidetalks")
	rest = strings.TrimPrefix(rest, "/")
	parts := strings.SplitN(rest, "/", 2)
	id := parts[0]
	action := ""
	if len(parts) == 2 {
		action = parts[1]
	}
	if id == "" {
		// GET /v1/sidetalks[?agent=ID] lists sidetalks
		agent := r.URL.Query().Get("agent")
		if agent == "" {
			writeJSON(w, 400, map[string]any{"error": "agent query or id is required"})
			return
		}
		list, err := c.db.ListSidetalks(r.Context(), agent)
		if err != nil {
			writeJSON(w, 500, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, 200, list)
		return
	}
	if action == "cancel" && r.Method == http.MethodPost {
		c.CancelSidetalk(id)
	}
	st, err := c.db.GetSidetalk(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeJSON(w, 404, map[string]any{"error": "sidetalk not found"})
		return
	}
	if err != nil {
		writeJSON(w, 500, map[string]any{"error": err.Error()})
		return
	}
	writeJSON(w, 200, st)
}

// handleWatchers routes /v1/watchers[/{id}[/status]]: list all watchers or
// manage one (PATCH status: active|achieved|exhausted|disabled, DELETE).
func (c *Core) handleWatchers(w http.ResponseWriter, r *http.Request) {
	rest := strings.TrimPrefix(r.URL.Path, "/v1/watchers")
	rest = strings.TrimPrefix(rest, "/")
	if rest == "" {
		agent := r.URL.Query().Get("agent")
		status := r.URL.Query().Get("status")
		ws, err := c.db.ListWatchers(r.Context(), agent, status)
		if err != nil {
			writeJSON(w, 500, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, 200, ws)
		return
	}
	parts := strings.SplitN(rest, "/", 2)
	id := parts[0]
	action := ""
	if len(parts) == 2 {
		action = parts[1]
	}
	if r.Method == http.MethodDelete && action == "" {
		if err := c.db.DeleteWatcher(r.Context(), id); err != nil {
			writeJSON(w, 500, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, 200, map[string]any{"ok": true})
		return
	}
	if action == "status" && r.Method == http.MethodPost {
		var req struct {
			Status string `json:"status"`
		}
		if err := decode(r, &req); err != nil || req.Status == "" {
			writeJSON(w, 400, map[string]any{"error": "status is required"})
			return
		}
		if err := c.db.SetWatcherStatus(r.Context(), id, req.Status); err != nil {
			writeJSON(w, 500, map[string]any{"error": err.Error()})
			return
		}
	}
	wt, err := c.db.GetWatcher(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeJSON(w, 404, map[string]any{"error": "watcher not found"})
		return
	}
	if err != nil {
		writeJSON(w, 500, map[string]any{"error": err.Error()})
		return
	}
	writeJSON(w, 200, wt)
}
