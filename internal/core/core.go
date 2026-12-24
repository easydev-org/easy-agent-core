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

	"github.com/easydev-org/easy-agent-core/internal/llm"
	"github.com/easydev-org/easy-agent-core/internal/mq"
	"github.com/easydev-org/easy-agent-core/arp"
	"github.com/easydev-org/easy-agent-core/internal/store"
)

// Config configures the core.
type Config struct {
	ReplicaID    string
	LLMBaseURL   string
	LLMAPIKey    string
	Model        string
	LeaseTTL     time.Duration
	ScanEvery    time.Duration
	MaxSteps     int
	ServiceToken string
	WorkspaceURL string // resource service URL override by service id is via RESOURCE_URL_<SERVICE>
	FilesDir     string // local disk dir for the public file service
	FilesURL     string // public file service base URL (default http://127.0.0.1:8080)
}

// Core is the agent runtime.
type Core struct {
	cfg    Config
	db     *store.Store
	q      mq.Queue
	llm    *llm.Client

	mu      sync.Mutex
	running map[string]bool // agents with a local turn goroutine
	svc     map[string]arp.Manifest
	arp     *arpBridge
	files   *fileService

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
	if cfg.ReplicaID == "" {
		h, _ := os.Hostname()
		cfg.ReplicaID = fmt.Sprintf("%s-%d", h, os.Getpid())
	}
	ctx, cancel := context.WithCancel(context.Background())
	c := &Core{cfg: cfg, db: db, q: q, running: map[string]bool{}, svc: map[string]arp.Manifest{}, ctx: ctx, cancel: cancel}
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
		if n, err := c.q.Pending(ctx, a.ID); err != nil || n == 0 {
			continue
		}
		c.tryStart(a.ID)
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

// runAgent claims the JetStream KV turn lease and drains pending inbox
// messages through the agent's durable NATS consumer.
func (c *Core) runAgent(agentID string) {
	ctx, cancel := context.WithTimeout(c.ctx, 30*time.Minute)
	defer cancel()
	token := fmt.Sprintf("%s:%d", c.cfg.ReplicaID, time.Now().UnixNano())
	ok, err := c.q.Claim(ctx, agentID, token, c.cfg.LeaseTTL)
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
		_ = c.q.Release(rctx, agentID, token)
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
				renewed, rerr := c.q.Renew(context.Background(), agentID, token, c.cfg.LeaseTTL)
				if rerr != nil || !renewed {
					close(lost)
					cancel()
					return
				}
			}
		}
	}()
	defer close(hbDone)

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
		reason, err := c.turn(ctx, agent, items)
		if err != nil {
			slog.Warn("turn failed", "agent", agentID, "err", err, "dur", time.Since(tstart))
			reason = endError
		} else {
			slog.Info("turn done", "agent", agentID, "reason", reason, "dur", time.Since(tstart))
		}
		// Terminal tools are report and ask: both move the agent to idle.
		// Async/non-terminal ends (resource invoke, max-steps) stay working.
		if reason == endReport || reason == endAsk {
			_ = c.db.SetActivity(context.Background(), agentID, "idle")
		} else {
			_ = c.db.SetActivity(context.Background(), agentID, "working")
		}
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
		grants, _ := c.db.ListGrants(ctx, agentID)
		b, _ := json.Marshal(map[string]any{"grants": grants})
		return string(b), false, false
	case "request":
		return c.createResourceRequest(ctx, agentID, args)
	case "invoke":
		return "resource action=invoke was removed: use the separate invoke tool (resource_type, resource_id, method, args)", false, false
	}
	return "unknown resource action " + action + " (use list|get|status|request|release)", false, false
}

// runInvokeTool is the standalone `invoke` tool: async resource call that ends the turn.
func (c *Core) runInvokeTool(ctx context.Context, agentID string, args map[string]any) (string, bool, bool) {
	rt, _ := args["resource_type"].(string)
	rid, _ := args["resource_id"].(string)
	method, _ := args["method"].(string)
	if rt == "" || rid == "" || method == "" {
		return "invoke rejected: resource_type, resource_id and method are required", false, false
	}
	reqArgs, _ := json.Marshal(args["args"])
	if string(reqArgs) == "null" {
		reqArgs = []byte("{}")
	}
	callID := fmt.Sprintf("call_%d", time.Now().UnixNano())
	svcID, manifest, me, err := c.resolveMethod(rt, method)
	if err != nil {
		return "invoke rejected: " + err.Error(), false, false
	}
	// Platform-side grant check.
	ok, gerr := c.db.CheckGrant(ctx, agentID, rt, rid, method, me.RequiredScope)
	if gerr != nil {
		return "invoke rejected: " + gerr.Error(), false, false
	}
	if !ok {
		return "invoke rejected: forbidden (agent has no grant for this resource/method)", false, false
	}
	inv := store.Invocation{CallID: callID, AgentID: agentID, ServiceID: svcID, ResourceType: rt, ResourceID: rid,
		Method: method, Args: reqArgs, Status: "pending"}
	if err := c.db.CreateInvocation(ctx, inv); err != nil {
		return "invoke failed: " + err.Error(), false, false
	}
	_ = manifest
	// ARP over NATS: fire-and-forget; the turn ends immediately and the
	// result arrives later on agent.res.<svc>.result.
	go c.sendInvokeARP(svcID, inv)
	return fmt.Sprintf("accepted: call_id=%s (result will arrive as a message)", callID), true, true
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
	ResourceType string            `json:"resource_type"`
	ResourceID   string            `json:"resource_id"`
	Description  string            `json:"description,omitempty"`
	Granted      bool              `json:"granted"`
	Methods      []arp.Method `json:"methods,omitempty"`
}

// listVisible returns resource types the agent has a grant for.
func (c *Core) listVisible(ctx context.Context, agentID, filter string) []visibleResource {
	grants, _ := c.db.ListGrants(ctx, agentID)
	c.mu.Lock()
	svcs := make([]arp.Manifest, 0, len(c.svc))
	for _, m := range c.svc {
		svcs = append(svcs, m)
	}
	c.mu.Unlock()
	sort.Slice(svcs, func(i, j int) bool { return svcs[i].ServiceID < svcs[j].ServiceID })
	var out []visibleResource
	for _, g := range grants {
		if !g.Active || (g.ExpiresAt != nil && g.ExpiresAt.Before(time.Now())) {
			continue
		}
		for _, m := range svcs {
			for _, rt := range m.ResourceTypes {
				if filter != "" && rt.Type != filter {
					continue
				}
				if g.ResourceType != "*" && g.ResourceType != rt.Type {
					continue
				}
				var methods []arp.Method
				for _, me := range rt.Methods {
					if g.Method != "*" && g.Method != me.MethodID {
						continue
					}
					if g.Scope != "" && g.Scope != "*" && me.RequiredScope != "" && me.RequiredScope != g.Scope {
						continue
					}
					methods = append(methods, me)
				}
				if len(methods) == 0 {
					continue
				}
				out = append(out, visibleResource{ResourceType: rt.Type, ResourceID: g.ResourceID, Description: rt.Description,
					Granted: true, Methods: methods})
			}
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
