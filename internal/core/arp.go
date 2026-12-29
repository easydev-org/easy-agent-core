package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/easydev-org/easy-agent-core/arp"
	"github.com/easydev-org/easy-agent-core/internal/mq"
	"github.com/easydev-org/easy-agent-core/internal/store"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// arpBridge wires the core to resource services over NATS per ARP v1.
type arpBridge struct {
	core    *Core
	nc      *nats.Conn
	js      jetstream.JetStream
	mu      sync.Mutex
	seen    map[string]bool                   // event dedup (bounded-ish; v1 prototype)
	verdict map[string]chan arp.ResultPayload // waiting invoke tool call for ack/early result
}

func (c *Core) startARP(ctx context.Context) error {
	nc := c.q.(*mq.NATS).Conn()
	js, err := jetstream.New(nc)
	if err != nil {
		return err
	}
	// Ensure streams (idempotent, same definitions as the SDK).
	for _, cfg := range []jetstream.StreamConfig{
		{Name: "RES_INVOKE", Subjects: []string{"agent.res.*.invoke", "agent.res.*.cancel"}, Storage: jetstream.FileStorage, MaxAge: time.Hour},
		{Name: "RES_RESULT", Subjects: []string{"agent.res.*.ack", "agent.res.*.progress", "agent.res.*.result"}, Storage: jetstream.FileStorage, MaxAge: 24 * time.Hour},
		{Name: "RES_MANIFEST", Subjects: []string{"agent.res.*.manifest"}, Storage: jetstream.FileStorage, MaxAge: 30 * 24 * time.Hour},
		{Name: "RES_PROVISION", Subjects: []string{"agent.res.*.provision", "agent.res.*.deprovision"}, Storage: jetstream.FileStorage, MaxAge: 24 * time.Hour},
		{Name: "RES_PROVISION_RESULT", Subjects: []string{"agent.res.*.provision_result"}, Storage: jetstream.FileStorage, MaxAge: 24 * time.Hour},
		{Name: "RES_EVENT", Subjects: []string{"agent.res.*.event"}, Storage: jetstream.FileStorage, MaxAge: 24 * time.Hour},
	} {
		if _, err := js.CreateOrUpdateStream(ctx, cfg); err != nil {
			return fmt.Errorf("arp core stream %s: %w", cfg.Name, err)
		}
	}
	b := &arpBridge{core: c, nc: nc, js: js, seen: map[string]bool{}, verdict: map[string]chan arp.ResultPayload{}}
	c.arp = b
	// Durable consumer for all results (ack/progress/result).
	cons, err := js.CreateOrUpdateConsumer(ctx, "RES_RESULT", jetstream.ConsumerConfig{
		Durable: "core-results", FilterSubject: "agent.res.*.result", AckPolicy: jetstream.AckExplicitPolicy, AckWait: 30 * time.Second,
		DeliverPolicy: jetstream.DeliverNewPolicy,
	})
	if err != nil {
		return err
	}
	if _, err := cons.Consume(func(m jetstream.Msg) {
		b.handleResult(m.Data())
		_ = m.Ack()
	}); err != nil {
		return err
	}
	ackCons, err := js.CreateOrUpdateConsumer(ctx, "RES_RESULT", jetstream.ConsumerConfig{
		Durable: "core-acks", FilterSubject: "agent.res.*.ack", AckPolicy: jetstream.AckExplicitPolicy, AckWait: 30 * time.Second,
		DeliverPolicy: jetstream.DeliverNewPolicy,
	})
	if err != nil {
		return err
	}
	if _, err := ackCons.Consume(func(m jetstream.Msg) {
		b.handleAck(m.Data())
		_ = m.Ack()
	}); err != nil {
		return err
	}
	progCons, err := js.CreateOrUpdateConsumer(ctx, "RES_RESULT", jetstream.ConsumerConfig{
		Durable: "core-progress", FilterSubject: "agent.res.*.progress", AckPolicy: jetstream.AckExplicitPolicy, AckWait: 30 * time.Second,
		DeliverPolicy: jetstream.DeliverNewPolicy,
	})
	if err != nil {
		return err
	}
	if _, err := progCons.Consume(func(m jetstream.Msg) {
		b.handleProgress(m.Data())
		_ = m.Ack()
	}); err != nil {
		return err
	}
	evCons, err := js.CreateOrUpdateConsumer(ctx, "RES_EVENT", jetstream.ConsumerConfig{
		Durable: "core-events", FilterSubject: "agent.res.*.event", AckPolicy: jetstream.AckExplicitPolicy, AckWait: 30 * time.Second,
	})
	if err != nil {
		return err
	}
	if _, err := evCons.Consume(func(m jetstream.Msg) {
		b.handleEvent(m.Data())
		_ = m.Ack()
	}); err != nil {
		return err
	}
	prov, err := js.CreateOrUpdateConsumer(ctx, "RES_PROVISION_RESULT", jetstream.ConsumerConfig{
		Durable: "core-provision", FilterSubject: "agent.res.*.provision_result", AckPolicy: jetstream.AckExplicitPolicy, AckWait: 30 * time.Second,
	})
	if err != nil {
		return err
	}
	if _, err := prov.Consume(func(m jetstream.Msg) {
		b.handleProvisionResult(m.Data())
		_ = m.Ack()
	}); err != nil {
		return err
	}
	man, err := js.CreateOrUpdateConsumer(ctx, "RES_MANIFEST", jetstream.ConsumerConfig{
		Durable: "core-manifests", FilterSubject: "agent.res.*.manifest", AckPolicy: jetstream.AckExplicitPolicy, AckWait: 30 * time.Second,
	})
	if err != nil {
		return err
	}
	if _, err := man.Consume(func(m jetstream.Msg) {
		b.handleManifest(m.Data())
		_ = m.Ack()
	}); err != nil {
		return err
	}
	_ = nc.Flush()
	return nil
}

func (b *arpBridge) handleManifest(data []byte) {
	var env arp.Envelope
	if json.Unmarshal(data, &env) != nil || env.Type != arp.TypeManifest {
		return
	}
	var m arp.Manifest
	if json.Unmarshal(env.Payload, &m) != nil || m.ServiceID == "" {
		return
	}
	raw, _ := json.Marshal(m)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := b.core.db.UpsertService(ctx, m.ServiceID, raw); err != nil {
		slog.Warn("arp manifest store", "err", err)
		return
	}
	b.core.mu.Lock()
	b.core.svc[m.ServiceID] = m
	b.core.mu.Unlock()
	slog.Info("arp manifest registered", "service", m.ServiceID, "version", m.InterfaceVersion, "types", len(m.ResourceTypes))
}

func (b *arpBridge) handleAck(data []byte) {
	var env arp.Envelope
	if json.Unmarshal(data, &env) != nil || env.Type != arp.TypeAck || env.CallID == "" {
		return
	}
	var p arp.AckPayload
	if json.Unmarshal(env.Payload, &p) != nil {
		return
	}
	if !p.Accepted {
		v := arp.ResultPayload{OK: false, Error: p.Error}
		if v.Error == nil {
			v.Error = arp.NewError(arp.ErrInvalidArgs, "invoke rejected by resource service", nil)
		}
		b.deliverVerdict(env.CallID, v)
		return
	}
	// accepted: return the ack to the waiting invoke tool call, keep the
	// invocation in accepted state; the real result still arrives as a message.
	b.deliverVerdict(env.CallID, arp.ResultPayload{OK: true,
		Result: json.RawMessage(`{"accepted":true,"call_id":"` + env.CallID + `","note":"invoke accepted by resource service; the real result will arrive later as a message"}`)})
}

func (b *arpBridge) handleResult(data []byte) {
	var env arp.Envelope
	if json.Unmarshal(data, &env) != nil || env.Type != arp.TypeResult || env.CallID == "" {
		return
	}
	var p arp.ResultPayload
	if json.Unmarshal(env.Payload, &p) != nil {
		return
	}
	// Early rejection (invalid_args, forbidden, api_changed, ...) for a call
	// whose invoke tool is still waiting: that error is the synchronous tool
	// result; do NOT also enqueue it as an inbox message.
	if !p.OK && b.deliverVerdict(env.CallID, p) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		errJSON, _ := json.Marshal(p.Error)
		_, _ = b.core.db.FinishInvocation(ctx, env.CallID, "failed", nil, errJSON)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	inv, err := b.core.db.GetInvocation(ctx, env.CallID)
	if err != nil {
		return
	}
	status := "done"
	if !p.OK {
		status = "failed"
	}
	var errJSON json.RawMessage
	if p.Error != nil {
		errJSON, _ = json.Marshal(p.Error)
	}
	// Finish the invocation and record its pending notification in the
	// transactional outbox atomically: a crash after this commit still delivers
	// the result on the next boot (the outbox dispatcher publishes unsent rows).
	body, _ := json.Marshal(map[string]any{
		"call_id": env.CallID, "resource_type": inv.ResourceType, "resource_id": inv.ResourceID,
		"method": inv.Method, "ok": p.OK, "result": rawOrNil(p.Result), "error": p.Error, "role": p.Role,
	})
	obID := store.OutboxResultID(env.CallID)
	updated, err := b.core.db.FinishInvocationAndOutbox(ctx, env.CallID, status, p.Result, errJSON, store.OutboxItem{
		ID: obID, AgentID: inv.AgentID, Source: "resource", Kind: "result", Body: string(body),
		CallID: env.CallID, DedupKey: obID,
	})
	if err != nil || !updated {
		return // duplicate / already terminal
	}
	// Child resources (branch, PR, issue) returned by a resource method: add them to
	// the calling agent's account for that service automatically (provider
	// creates/updates the account's resource list).
	if p.OK && len(p.Result) > 0 {
		var res map[string]any
		if json.Unmarshal(p.Result, &res) == nil {
			for key, typ := range map[string]string{"branch_resource_id": "github.branch", "pr_resource_id": "github.pr", "issue_resource_id": "github.issue"} {
				if rid, _ := res[key].(string); rid != "" {
					_, _ = b.core.addAccountResource(ctx, inv.AgentID, inv.ServiceID, typ, rid, "developer", "", 0, "auto")
				}
			}
		}
	}
	if p.Error != nil && p.Error.Code == arp.ErrAPIChanged {
		b.core.noteAPIChanged(inv.ServiceID)
	}
	// Publish immediately (low latency); if it fails the outbox loop retries.
	if err := b.core.q.Publish(ctx, mq.Message{AgentID: inv.AgentID, Source: "resource", Kind: "result",
		Body: body, CallID: env.CallID, DedupKey: obID}); err == nil {
		_ = b.core.db.MarkOutboxSent(ctx, obID)
	}
}

func rawOrNil(r json.RawMessage) any {
	if len(r) == 0 {
		return nil
	}
	var v any
	_ = json.Unmarshal(r, &v)
	return v
}

// handleProgress forwards a resource service's in-flight progress envelope to
// the agent that owns the invocation, as a live-only (ephemeral) tool-progress
// frame. It is display-only: the final result still arrives through the
// durable tool.result event / result message.
func (b *arpBridge) handleProgress(data []byte) {
	var env arp.Envelope
	if json.Unmarshal(data, &env) != nil || env.Type != arp.TypeProgress || env.CallID == "" {
		return
	}
	var p arp.ProgressPayload
	if json.Unmarshal(env.Payload, &p) != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	inv, err := b.core.db.GetInvocation(ctx, env.CallID)
	if err != nil || inv.AgentID == "" {
		return
	}
	params := map[string]any{
		"call_id": env.CallID, "toolCallId": env.CallID,
		"name": inv.Method, "method": inv.Method,
		"resource_type": inv.ResourceType, "resource_id": inv.ResourceID,
	}
	if p.Percent != 0 {
		params["percent"] = p.Percent
	}
	if p.Message != "" {
		params["message"] = p.Message
	}
	if len(p.Extra) > 0 {
		params["metadata"] = p.Extra
	}
	b.core.emitEphemeral(inv.AgentID, "tool-progress", params)
}

func (b *arpBridge) handleEvent(data []byte) {
	var env arp.Envelope
	if json.Unmarshal(data, &env) != nil || env.Type != arp.TypeEvent {
		return
	}
	var p arp.EventPayload
	if json.Unmarshal(env.Payload, &p) != nil {
		return
	}
	key := env.EventID
	if p.DedupKey != "" {
		key += "|" + p.DedupKey
	}
	b.mu.Lock()
	if b.seen[key] {
		b.mu.Unlock()
		return
	}
	b.seen[key] = true
	b.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	// Events carry account_id(s): core maps account_id → agent_id via the
	// agent_accounts binding table and delivers to agent.inbox.<agent_id>.
	// Providers that omit account ids fall back to the account-resource read
	// cache (accounts known to hold this resource).
	svcID := env.ServiceID
	accountIDs := append([]string(nil), p.AccountIDs...)
	if p.AccountID != "" && !containsString(accountIDs, p.AccountID) {
		accountIDs = append(accountIDs, p.AccountID)
	}
	seen := map[string]bool{}
	var agents []string
	addAgent := func(a string) {
		if a != "" && !seen[a] {
			seen[a] = true
			agents = append(agents, a)
		}
	}
	if len(accountIDs) == 0 {
		// Fallback: account-resource read cache (accounts holding this resource).
		if rows, err := b.core.db.AccountsHoldingResource(ctx, p.ResourceType, p.ResourceID); err == nil {
			for _, r := range rows {
				if r.ExpiresAt != nil && r.ExpiresAt.Before(time.Now()) {
					continue
				}
				if svcID == "" {
					svcID = r.ServiceID
				}
				accountIDs = append(accountIDs, r.AccountID)
			}
		}
	}
	for _, aid := range accountIDs {
		svc := svcID
		if svc == "" {
			svc, _ = b.core.db.GetAccountService(ctx, aid)
		}
		bound, _ := b.core.db.AgentsForAccount(ctx, svc, aid)
		if svc == "" || len(bound) == 0 {
			all, _ := b.core.db.ListAccountBindings(ctx, "")
			for _, bd := range all {
				if bd.AccountID == aid && (svc == "" || bd.ServiceID == svc) {
					bound = append(bound, bd.AgentID)
				}
			}
		}
		for _, a := range bound {
			addAgent(a)
		}
	}
	for _, agentID := range agents {
		body, _ := json.Marshal(map[string]any{"event_type": p.EventType, "resource_type": p.ResourceType,
			"resource_id": p.ResourceID, "payload": rawOrNil(p.Payload)})
		_ = b.core.q.Publish(ctx, mq.Message{AgentID: agentID, Source: "resource", Kind: "event", Body: body})
	}
}

func containsString(ss []string, v string) bool {
	for _, s := range ss {
		if s == v {
			return true
		}
	}
	return false
}

// sendInvokeARP publishes an Invoke envelope to NATS and WAITS synchronously
// for the resource service's verdict: an ack (accepted), or an early
// result/error (invalid_args, forbidden, api_changed, unknown resource/method,
// ...). The verdict becomes the invoke tool's tool result; only after "accepted"
// does the turn end and the real result arrive later as a resource/result
// message.
// invokeLanguage returns the agent's working language (zh/en) for an invocation.
func (c *Core) invokeLanguage(agentID string) string {
	if a, aerr := c.db.GetAgent(context.Background(), agentID); aerr == nil {
		return normalizeLang(a.Language)
	}
	return "en"
}

func (c *Core) sendInvokeARP(svcID string, inv store.Invocation) (arp.ResultPayload, bool) {
	// Account id: core binds each (agent, service) to exactly one account and
	// injects it into every invoke payload (like lang). The provider judges
	// resource-level permission from the account's resource list.
	accountID, _ := c.db.AccountForAgent(context.Background(), inv.AgentID, svcID)
	payload := arp.InvokePayload{
		ResourceType: inv.ResourceType, ResourceID: inv.ResourceID, Method: inv.Method,
		AccountID: accountID,
		Lang:      c.invokeLanguage(inv.AgentID),
		Args:      inv.Args, IdempotencyKey: inv.CallID, DeadlineMS: 300000, Attempt: 1,
	}
	raw, _ := json.Marshal(payload)
	env := arp.Envelope{Protocol: arp.Version, Type: arp.TypeInvoke, MsgID: newID16(), TS: time.Now().UTC().Format(time.RFC3339Nano),
		ServiceID: svcID, CallID: inv.CallID, Caller: &arp.Caller{}, Payload: raw,
		DedupKey: "invoke:" + inv.CallID + ":1"}
	b, _ := json.Marshal(env)
	nc := c.q.(*mq.NATS).Conn()
	msg := &nats.Msg{Subject: "agent.res." + svcID + ".invoke", Data: b,
		Header: nats.Header{"Nats-Msg-Id": []string{env.DedupKey}}}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if c.arp == nil {
		return arp.ResultPayload{OK: false, Error: arp.NewError(arp.ErrUnavailable, "arp bridge not started", nil)}, false
	}
	verdictCh := make(chan arp.ResultPayload, 1)
	c.arp.mu.Lock()
	c.arp.verdict[inv.CallID] = verdictCh
	c.arp.mu.Unlock()
	defer func() {
		c.arp.mu.Lock()
		delete(c.arp.verdict, inv.CallID)
		c.arp.mu.Unlock()
	}()
	if _, err := c.arp.js.PublishMsg(ctx, msg); err != nil {
		slog.Error("arp publish invoke", "call", inv.CallID, "err", err)
		return arp.ResultPayload{OK: false, Error: arp.NewError(arp.ErrUnavailable, "publish invoke failed: "+err.Error(), nil)}, false
	}
	_ = nc.FlushTimeout(2 * time.Second)
	var v arp.ResultPayload
	select {
	case v = <-verdictCh:
	case <-time.After(15 * time.Second):
		return arp.ResultPayload{OK: false, Error: arp.NewError(arp.ErrTimeout, "resource service did not acknowledge the invoke (no ack/result within 15s); the call may still be executing", nil)}, false
	}
	if !v.OK {
		// synchronous rejection (invalid_args / forbidden / api_changed / ...):
		// the invocation ends here and the error is the tool result.
		return v, false
	}
	_, _ = c.db.MarkInvocationStatus(context.Background(), inv.CallID, "pending", "accepted")
	return v, true
}

func (b *arpBridge) deliverVerdict(callID string, v arp.ResultPayload) bool {
	b.mu.Lock()
	ch := b.verdict[callID]
	b.mu.Unlock()
	if ch == nil {
		return false
	}
	select {
	case ch <- v:
	default:
	}
	return true
}

func (c *Core) noteAPIChanged(serviceID string) {
	slog.Warn("resource api changed; refresh manifest for agent", "service", serviceID)
}

func newID16() string {
	var b [16]byte
	if _, err := randRead(b[:]); err != nil {
		return fmt.Sprintf("%d", time.Now().UnixNano())
	}
	return fmt.Sprintf("%x", b)
}

var _ = errors.New
var _ = strings.TrimSpace

func (c *Core) failInvocation(inv store.Invocation, msg string) error {
	errJSON, _ := json.Marshal(arp.Error{Code: arp.ErrUnavailable, Message: msg})
	body, _ := json.Marshal(map[string]any{"call_id": inv.CallID, "resource_type": inv.ResourceType, "resource_id": inv.ResourceID,
		"method": inv.Method, "ok": false, "error": map[string]any{"code": arp.ErrUnavailable, "message": msg}})
	obID := store.OutboxResultID(inv.CallID)
	ok, _ := c.db.FinishInvocationAndOutbox(context.Background(), inv.CallID, "failed", nil, errJSON, store.OutboxItem{
		ID: obID, AgentID: inv.AgentID, Source: "resource", Kind: "result", Body: string(body),
		CallID: inv.CallID, DedupKey: obID,
	})
	if !ok {
		return nil
	}
	if err := c.q.Publish(context.Background(), mq.Message{AgentID: inv.AgentID, Source: "resource", Kind: "result",
		Body: body, CallID: inv.CallID, DedupKey: obID}); err == nil {
		_ = c.db.MarkOutboxSent(context.Background(), obID)
	}
	return nil
}
