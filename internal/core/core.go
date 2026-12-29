// Package core is the easy-agent runtime: agent state (online/offline +
// idle/working), the DB-backed inbox, the single-writer turn loop, the three
// native tools (todo, report, resource, invoke, ask) and the resource gateway.
package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/easydev-org/easy-agent-core/arp"
	"github.com/easydev-org/easy-agent-core/internal/llm"
	"github.com/easydev-org/easy-agent-core/internal/mq"
	"github.com/easydev-org/easy-agent-core/internal/store"
)

// Config configures the core.
type Config struct {
	ReplicaID  string
	LLMBaseURL string
	LLMAPIKey  string
	Model      string
	LeaseTTL   time.Duration
	ScanEvery  time.Duration
	MaxSteps   int
	// ResumeMaxAttempts is the per-turn retry budget: how many times a turn
	// orphaned by a crash/restart is resumed before it is terminalized.
	ResumeMaxAttempts int
	ServiceToken      string
	WorkspaceURL      string        // resource service URL override by service id is via RESOURCE_URL_<SERVICE>
	FilesDir          string        // local disk dir for the public file service
	FilesURL          string        // public file service base URL (default http://127.0.0.1:8080)
	WebUIDir          string        // webui dist directory served at /webui/ (empty = WEBUI_DIR env)
	WebUIPoll         time.Duration // webui dist poll interval (default 3s)
}

// Core is the agent runtime.
type Core struct {
	cfg Config
	db  *store.Store
	q   mq.Queue
	llm *llm.Client

	mu      sync.Mutex
	running map[string]bool // agents with a local turn goroutine
	svc     map[string]arp.Manifest
	arp     *arpBridge
	files   *fileService
	hub     *eventHub
	global  *globalHub

	ctx    context.Context
	cancel context.CancelFunc
}

func New(cfg Config, db *store.Store, q mq.Queue) *Core {
	if cfg.FilesDir != "" {
		// initialized below after c is built
	}
	if cfg.LeaseTTL <= 0 {
		cfg.LeaseTTL = 30 * time.Second
	}
	if cfg.ScanEvery <= 0 {
		cfg.ScanEvery = 2 * time.Second
	}
	if cfg.MaxSteps <= 0 {
		cfg.MaxSteps = 12
	}
	if cfg.ResumeMaxAttempts <= 0 {
		cfg.ResumeMaxAttempts = 10
	}
	if cfg.ReplicaID == "" {
		h, _ := os.Hostname()
		cfg.ReplicaID = fmt.Sprintf("%s-%d", h, os.Getpid())
	}
	ctx, cancel := context.WithCancel(context.Background())
	c := &Core{cfg: cfg, db: db, q: q, running: map[string]bool{}, svc: map[string]arp.Manifest{}, hub: newEventHub(), global: newGlobalHub(), ctx: ctx, cancel: cancel}
	if cfg.FilesDir != "" {
		c.files = newFileService(db, cfg.FilesDir)
	}
	if cfg.LLMBaseURL != "" {
		c.llm = llm.New(llm.ProviderCredentials{BaseURL: cfg.LLMBaseURL, APIKey: cfg.LLMAPIKey}, nil)
	}
	return c
}

// Start launches the wake subscriber and the fallback scanner.
func (c *Core) Start() {
	if err := c.startARP(c.ctx); err != nil {
		slog.Error("arp bridge start failed", "err", err)
		os.Exit(1)
	}
	go c.wakeLoop()
	go c.scanLoop()
	go c.loadServices()
	go c.outboxLoop()
	c.startEventListener()
	go c.watchWebUI()
	go c.recoverOnBoot()
}

func (c *Core) Stop() { c.cancel() }

func (c *Core) loadServices() {
	ctx, cancel := context.WithTimeout(c.ctx, 5*time.Second)
	defer cancel()
	raws, err := c.db.Services(ctx)
	if err != nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for id, raw := range raws {
		var m arp.Manifest
		if json.Unmarshal(raw, &m) == nil {
			m.ServiceID = id
			c.svc[id] = m
		}
	}
}

func (c *Core) wakeLoop() {
	ch := c.q.SubscribeWake()
	for {
		select {
		case <-c.ctx.Done():
			return
		case agentID := <-ch:
			c.tryStart(agentID)
		}
	}
}

func (c *Core) scanLoop() {
	t := time.NewTicker(c.cfg.ScanEvery)
	defer t.Stop()
	c.scanOnce()
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-t.C:
			c.scanOnce()
		}
	}
}

func (c *Core) scanOnce() {
	// Queue-based check (no DB-scan fallback): list agents from DB only for the
	// online flag, and ask NATS whether they have unread inbox messages.
	ctx, cancel := context.WithTimeout(c.ctx, 10*time.Second)
	defer cancel()
	rows, err := c.db.AllAgents(ctx)
	if err != nil {
		slog.Warn("list agents", "err", err)
		return
	}
	for _, a := range rows {
		if !a.Online {
			continue
		}
		// Claim left by a dead process (expired) → resume even with no pending
		// inbox message: the turn was interrupted mid-way.
		if claimed, err := c.db.ListClaimedAgents(ctx); err == nil {
			for _, ca := range claimed {
				if ca.AgentID == a.ID {
					c.tryStart(a.ID)
					break
				}
			}
		}
		if n, err := c.q.Pending(ctx, a.ID); err != nil || n == 0 {
			continue
		}
		c.tryStart(a.ID)
	}
}

// outboxLoop publishes pending notifications from the transactional outbox and
// marks them sent. A crash between the DB commit and the NATS publish leaves
// the row unsent; the next sweep (or the next boot) publishes it.
func (c *Core) outboxLoop() {
	t := time.NewTicker(500 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-t.C:
			c.dispatchOutbox()
		}
	}
}

func (c *Core) dispatchOutbox() {
	ctx, cancel := context.WithTimeout(c.ctx, 10*time.Second)
	defer cancel()
	items, err := c.db.UnsentOutbox(ctx, 100)
	if err != nil {
		return
	}
	for _, it := range items {
		msg := mq.Message{AgentID: it.AgentID, Source: it.Source, Kind: it.Kind, Body: json.RawMessage(it.Body), CallID: it.CallID, DedupKey: it.DedupKey}
		if err := c.q.Publish(ctx, msg); err != nil {
			slog.Warn("outbox publish failed", "id", it.ID, "err", err)
			return // retry next tick; keep order
		}
		_ = c.db.MarkOutboxSent(ctx, it.ID)
	}
}

// recoverOnBoot resumes turns orphaned by a crash or an unclean shutdown.
// A claim left in the DB with no terminal event is the signature; the budget
// (resume_attempts) prevents a crash-loop from retrying forever. A synthetic
// message tells the model the server restarted and not to repeat completed work.
func (c *Core) recoverOnBoot() {
	ctx, cancel := context.WithTimeout(c.ctx, 30*time.Second)
	defer cancel()
	// The event log is the source of truth: first repair any projection lag
	// (a crash between event append and projection, or mid-projection).
	if n, err := c.db.ProjectAllPending(ctx); err != nil {
		slog.Warn("recover: project pending events", "err", err)
	} else if n > 0 {
		slog.Info("recover: projected pending events", "events", n)
	}
	claimed, err := c.db.ListClaimedAgents(ctx)
	if err != nil {
		slog.Warn("recover: list claimed", "err", err)
		return
	}
	for _, ca := range claimed {
		// Only resume agents that are online (offline agents keep their claim
		// until they come online again).
		a, err := c.db.GetAgent(ctx, ca.AgentID)
		if err != nil || !a.Online {
			continue
		}
		attempts, ok, err := c.db.BumpResumeAttempts(ctx, ca.AgentID)
		if err != nil || !ok {
			continue
		}
		if attempts > c.cfg.ResumeMaxAttempts {
			// Budget exhausted: terminalize so it cannot crash-loop.
			body, _ := json.Marshal(map[string]any{"content": "[execution was interrupted repeatedly and will not be resumed automatically]", "status": "blocked", "kind": "system"})
			_, _, _ = c.db.AppendSynthetic(ctx, store.Message{AgentID: ca.AgentID, Role: "system", Content: body})
			_ = c.db.ClearClaimForced(ctx, ca.AgentID)
			_ = c.db.SetActivity(ctx, ca.AgentID, "idle")
			slog.Warn("recover: resume budget exhausted", "agent", ca.AgentID, "attempts", attempts)
			continue
		}
		// Expire the orphaned claim so this process can take it over immediately
		// (a boot-time recovery assumes the previous owner is dead).
		_ = c.db.MarkClaimShutdown(ctx, ca.AgentID, ca.ClaimOwner)
		// Tell the model it is continuing after a restart. This is delivered as
		// an inbox message so the resumed turn actually starts (the original
		// prompt's inbox message is still ack-pending in JetStream and would not
		// be redelivered until AckWait); the message id is deterministic per
		// claim, so a restart during recovery does not duplicate it.
		body, _ := json.Marshal(map[string]any{
			"text":    "The server restarted while you were working. Continue from where you left off without repeating completed work.",
			"system":  true,
			"restart": true,
		})
		_ = c.q.Publish(ctx, mq.Message{
			AgentID: ca.AgentID, Source: "system", Kind: "system", Body: body,
			DedupKey: fmt.Sprintf("restart:%s:%d", ca.AgentID, ca.ClaimAt),
		})
		// Expire the claim so this process can take it over immediately (the
		// previous owner is dead at boot), but keep the attempts counter.
		_ = c.db.MarkClaimShutdown(ctx, ca.AgentID, ca.ClaimOwner)
		_ = c.db.SetActivity(ctx, ca.AgentID, "working")
		slog.Info("recover: resuming orphaned turn", "agent", ca.AgentID, "attempts", attempts)
		c.tryStart(ca.AgentID)
	}
}

func (c *Core) tryStart(agentID string) {
	c.mu.Lock()
	if c.running[agentID] {
		c.mu.Unlock()
		return
	}
	c.running[agentID] = true
	c.mu.Unlock()
	go func() {
		defer func() {
			c.mu.Lock()
			delete(c.running, agentID)
			c.mu.Unlock()
		}()
		c.runAgent(agentID)
	}()
}

// runAgent acquires the single-writer turn lease from the DATABASE (durable
// claim), drains pending inbox messages through the agent's JetStream durable
// consumer, and runs turns. The claim is what makes crash recovery a database
// property: an orphaned claim is resumed on the next boot.
func (c *Core) runAgent(agentID string) {
	ctx, cancel := context.WithTimeout(c.ctx, 30*time.Minute)
	defer cancel()
	token := fmt.Sprintf("%s:%d", c.cfg.ReplicaID, time.Now().UnixNano())
	ok, err := c.db.ClaimLease(ctx, agentID, token, c.cfg.LeaseTTL)
	if err != nil || !ok {
		return
	}
	released := false
	release := func() {
		if released {
			return
		}
		released = true
		rctx, rc := context.WithTimeout(context.Background(), 5*time.Second)
		defer rc()
		// Terminal release resets the per-turn resume budget.
		_ = c.db.ReleaseLease(rctx, agentID, token, true)
	}
	defer release()

	lost := make(chan struct{})
	hbDone := make(chan struct{})
	go func() {
		t := time.NewTicker(c.cfg.LeaseTTL / 3)
		defer t.Stop()
		for {
			select {
			case <-hbDone:
				return
			case <-ctx.Done():
				return
			case <-t.C:
				renewed, rerr := c.db.RenewLease(context.Background(), agentID, token, c.cfg.LeaseTTL)
				if rerr != nil || !renewed {
					close(lost)
					cancel()
					return
				}
			}
		}
	}()
	defer close(hbDone)

	// If this run is stopped by shutdown (c.ctx done) rather than by a terminal
	// turn, keep the claim for the next boot: mark it expired so recovery takes
	// over immediately. On a terminal turn the deferred release cleared it.
	defer func() {
		if c.ctx.Err() != nil && !released {
			rctx, rc := context.WithTimeout(context.Background(), 2*time.Second)
			defer rc()
			_ = c.db.MarkClaimShutdown(rctx, agentID, token)
			released = true // do not reset the resume budget
		}
	}()

	agent, err := c.db.GetAgent(ctx, agentID)
	if err != nil {
		return
	}
	for {
		if ctx.Err() != nil {
			return
		}
		cur, err := c.db.GetAgent(ctx, agentID)
		if err != nil || !cur.Online {
			return // offline: leave messages unacknowledged in the consumer
		}
		items, err := c.q.Fetch(ctx, agentID, 50, 500*time.Millisecond)
		if err != nil {
			slog.Warn("inbox fetch", "agent", agentID, "err", err)
			return
		}
		if len(items) == 0 {
			if n, _ := c.q.Pending(ctx, agentID); n == 0 {
				return
			}
			continue
		}
		tstart := time.Now()
		runID := fmt.Sprintf("run_%d", time.Now().UnixNano())
		// Durable execution boundary: execution.started (projected to
		// agent_executions and surfaced as a durable status:busy frame).
		_, _ = c.db.AppendEventAndProject(ctx, agentID, store.EvExecutionStarted, map[string]any{"run_id": runID})
		reason, err := c.turn(ctx, agent, items, runID)
		if err != nil {
			slog.Warn("turn failed", "agent", agentID, "err", err, "dur", time.Since(tstart))
			reason = endError
		} else {
			slog.Info("turn done", "agent", agentID, "reason", reason, "dur", time.Since(tstart))
		}
		// Terminal tools are final-report and ask: they move the agent toward
		// idle. Async/non-terminal ends (resource invoke, max-steps) stay working.
		activity := "working"
		if reason == endReport || reason == endAsk {
			// Before going idle: in-flight invokes mean WAITING (no watcher, no
			// idle nudges); otherwise run the idle gate (todo reminder first,
			// then goal watcher asking for goal-check). A published nudge wakes
			// the agent for another turn, so it stays working.
			if n, _ := c.db.InFlightInvocations(context.Background(), agentID); n > 0 {
				activity = "waiting"
			} else if act, _ := c.db.GetAgent(context.Background(), agentID); c.maybeIdleNudges(context.Background(), act) {
				activity = "working" // nudge published: stays working
			} else {
				activity = "idle"
			}
		}
		// Durable execution boundary BEFORE the claim/lease is released, so a
		// next turn's execution.started cannot land first and close this live
		// turn mid-flight (the old status:idle ordering rule, now replayable).
		endParams := map[string]any{"run_id": runID, "reason": reason, "activity": activity}
		if err != nil {
			endParams["error"] = err.Error()
		}
		_, _ = c.db.AppendEventAndProject(context.Background(), agentID, store.EvExecutionEnded, endParams)
		for i := range items {
			_ = items[i].Ack()
		}
		if len(c.svc) == 0 {
			c.loadServices()
		}
	}
}

func (c *Core) runResourceTool(ctx context.Context, agentID string, args map[string]any) (string, bool, bool) {
	action, _ := args["action"].(string)
	switch action {
	case "list":
		rt, _ := args["resource_type"].(string)
		out := c.listVisible(ctx, agentID, rt)
		b, _ := json.Marshal(out)
		return string(b), false, false
	case "get":
		rt, _ := args["resource_type"].(string)
		out := c.listVisible(ctx, agentID, rt)
		b, _ := json.Marshal(out)
		return string(b), false, false
	case "status":
		bindings, _ := c.db.ListAccountBindings(ctx, agentID)
		out := make([]map[string]any, 0, len(bindings))
		for _, bd := range bindings {
			var res []store.AccountResource
			if bd.AccountID != "" {
				res, _ = c.db.ListAccountResources(ctx, bd.AccountID)
			}
			if res == nil {
				res = []store.AccountResource{}
			}
			out = append(out, map[string]any{"service_id": bd.ServiceID, "account_id": bd.AccountID, "resources": res})
		}
		b, _ := json.Marshal(map[string]any{"accounts": out})
		return string(b), false, false
	case "request":
		return c.createResourceRequest(ctx, agentID, args)
	case "invoke":
		return "resource action=invoke was removed: use the separate invoke tool (resource_type, resource_id, method, args)", false, false
	}
	return "unknown resource action " + action + " (use list|get|status|request|release)", false, false
}

// runInvokeTool is the standalone `invoke` tool: async resource call whose
// tool result is the SYNCHRONOUS verdict from the resource service — either
// ack(accepted) (the call is being processed; the real result arrives later as
// a message and ends the turn), or an error (invalid_args / forbidden /
// api_changed / unknown method) with the method's params_schema as a hint so
// the model can correct the call in the SAME turn.
func (c *Core) runInvokeTool(ctx context.Context, agentID string, args map[string]any) (string, bool, bool) {
	lang := "en"
	if a, aerr := c.db.GetAgent(ctx, agentID); aerr == nil {
		lang = normalizeLang(a.Language)
	}
	rt, _ := args["resource_type"].(string)
	rid, _ := args["resource_id"].(string)
	method, _ := args["method"].(string)
	if rt == "" || rid == "" || method == "" {
		return c.invokeErrJSON("", "", "", lang, "invalid_args", map[string]any{
			"violations": []map[string]any{{"path": "resource_type|resource_id|method", "message": "resource_type, resource_id and method are required"}},
		}), false, false
	}
	reqArgs, _ := json.Marshal(args["args"])
	if string(reqArgs) == "null" {
		reqArgs = []byte("{}")
	}
	callID := fmt.Sprintf("call_%d", time.Now().UnixNano())
	svcID, _, _, err := c.resolveMethod(rt, method)
	if err != nil {
		// Hint: list the methods this resource type actually provides.
		var known []string
		c.mu.Lock()
		for _, m := range c.svc {
			for _, r := range m.ResourceTypes {
				if r.Type == rt {
					for _, x := range r.Methods {
						known = append(known, x.MethodID)
					}
				}
			}
		}
		c.mu.Unlock()
		sort.Strings(known)
		return c.invokeErrJSON("", rt, method, lang, "api_changed", map[string]any{
			"message":       err.Error(),
			"known_methods": known,
		}), false, false
	}
	// Platform-side check: core binds each (agent, service) to exactly one
	// account; no account → invoke rejected. Resource-level permission is NOT
	// judged here: the provider looks up (resource_type, resource_id) in the
	// account's resource list (using the account_id core injects into the invoke
	// payload) and returns forbidden if the account does not hold it or its role
	// is insufficient.
	accountID, aerr := c.db.AccountForAgent(ctx, agentID, svcID)
	if aerr != nil {
		return c.invokeErrJSON(callID, rt, method, lang, "internal", map[string]any{"message": aerr.Error()}), false, false
	}
	if accountID == "" {
		return c.invokeErrJSON(callID, rt, method, lang, "forbidden", map[string]any{
			"message": "agent has no account bound for service " + svcID + " (ask the administrator to bind an account and add the resource)",
		}), false, false
	}
	inv := store.Invocation{CallID: callID, AgentID: agentID, ServiceID: svcID, ResourceType: rt, ResourceID: rid,
		Method: method, Args: reqArgs, Status: "pending"}
	if err := c.db.CreateInvocation(ctx, inv); err != nil {
		return c.invokeErrJSON(callID, rt, method, lang, "internal", map[string]any{"message": err.Error()}), false, false
	}
	// Synchronous verdict: wait for the resource service's ack(accepted), or
	// its early rejection (invalid_args / forbidden / api_changed / ...). The
	// verdict is the invoke tool's tool result. Only an accepted call ends the
	// turn; the real result later arrives as a resource/result message.
	verdict, accepted := c.sendInvokeARP(svcID, inv)
	if !accepted {
		var e *arp.Error
		if verdict.Error != nil {
			e = verdict.Error
		} else {
			e = arp.NewError(arp.ErrUnavailable, "invoke failed", nil)
		}
		details := map[string]any{"message": e.Message}
		for k, v := range e.Details {
			details[k] = v
		}
		return c.invokeErrJSON(callID, rt, method, lang, e.Code, details), false, false
	}
	vb, _ := json.Marshal(map[string]any{
		"call_id": callID, "accepted": true,
		"note": "invoke accepted by the resource service (arguments validated). The real result will arrive later as a new resource/result message; end your turn now.",
	})
	return string(vb), true, true
}

// invokeErrJSON renders a failed invoke tool result. For validation/schema
// errors it includes the method's description and params_schema so the model
// can fix the call immediately.
func (c *Core) invokeErrJSON(callID, rt, method, lang, code string, details map[string]any) string {
	out := map[string]any{
		"call_id": callID, "ok": false,
		"error": map[string]any{"code": code, "message": details["message"], "details": details},
	}
	if rt != "" && method != "" {
		if _, _, me, err := c.resolveMethod(rt, method); err == nil {
			out["hint"] = map[string]any{
				"method":        me.MethodID,
				"description":   me.Description,
				"descriptions":  me.Descriptions,
				"params_schema": me.ParamsSchema,
			}
		}
	}
	b, _ := json.Marshal(out)
	return string(b)
}

func (c *Core) resolveMethod(rt, method string) (string, arp.Manifest, arp.Method, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for id, m := range c.svc {
		for _, r := range m.ResourceTypes {
			if r.Type != rt {
				continue
			}
			for _, me := range r.Methods {
				if me.MethodID == method {
					return id, m, me, nil
				}
			}
		}
	}
	return "", arp.Manifest{}, arp.Method{}, errors.New("no resource service provides " + rt + "." + method)
}

type visibleResource struct {
	ResourceType string       `json:"resource_type"`
	ResourceID   string       `json:"resource_id"`
	Description  string       `json:"description,omitempty"`
	Role         string       `json:"role,omitempty"`
	Granted      bool         `json:"granted"`
	Methods      []arp.Method `json:"methods,omitempty"`
}

// listVisible returns the resources/methods the agent can use: for each
// service the agent has an account on, the resources cached on that account
// (the provider's account store is the source of truth; core caches the list
// it manages).
func (c *Core) listVisible(ctx context.Context, agentID, filter string) []visibleResource {
	lang := "en"
	if a, aerr := c.db.GetAgent(ctx, agentID); aerr == nil {
		lang = normalizeLang(a.Language)
	}
	c.mu.Lock()
	svcs := make([]arp.Manifest, 0, len(c.svc))
	for _, m := range c.svc {
		svcs = append(svcs, m)
	}
	c.mu.Unlock()
	sort.Slice(svcs, func(i, j int) bool { return svcs[i].ServiceID < svcs[j].ServiceID })
	manifestBySvc := map[string]arp.Manifest{}
	for _, m := range svcs {
		manifestBySvc[m.ServiceID] = m
	}
	bindings, _ := c.db.ListAccountBindings(ctx, agentID)
	// account resources: (service, rt, rid, role, scope)
	type held struct {
		svc, rt, rid, role, scope string
	}
	var holds []held
	for _, b := range bindings {
		if b.AccountID == "" {
			continue
		}
		res, _ := c.db.ListAccountResources(ctx, b.AccountID)
		for _, r := range res {
			if r.ExpiresAt != nil && r.ExpiresAt.Before(time.Now()) {
				continue
			}
			holds = append(holds, held{b.ServiceID, r.ResourceType, r.ResourceID, r.Role, r.Scope})
		}
	}
	var out []visibleResource
	seen := map[string]bool{}
	for _, h := range holds {
		if filter != "" && h.rt != filter {
			continue
		}
		k := h.svc + "|" + h.rt + "|" + h.rid
		if seen[k] {
			continue
		}
		seen[k] = true
		lm, ok := manifestBySvc[h.svc]
		if !ok {
			continue
		}
		lm = arp.LocalizeManifest(lm, lang)
		for _, rt := range lm.ResourceTypes {
			if rt.Type != h.rt {
				continue
			}
			var methods []arp.Method
			for _, me := range rt.Methods {
				if h.scope != "" && h.scope != "*" && me.RequiredScope != "" && me.RequiredScope != h.scope {
					continue
				}
				methods = append(methods, me)
			}
			if len(methods) == 0 {
				continue
			}
			out = append(out, visibleResource{ResourceType: rt.Type, ResourceID: h.rid, Description: rt.Description,
				Role: h.role, Granted: true, Methods: methods})
		}
	}
	if out == nil {
		out = []visibleResource{}
	}
	return out
}

func (c *Core) resourceServiceURL(serviceID string) string {
	if v := os.Getenv("RESOURCE_URL_" + strings.ToUpper(strings.ReplaceAll(serviceID, "-", "_"))); v != "" {
		return v
	}
	return ""
}
