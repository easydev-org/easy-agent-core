package core

import (
	"context"
	"testing"
	"time"

	"github.com/easydev-org/easy-agent-core/internal/store"
)

func TestLeaseClaimRenewRelease(t *testing.T) {
	ctx := context.Background()
	db := newTestStore(t)
	_, _ = db.CreateAgent(ctx, "a1", "a1", "m", "", true)

	// first claim wins
	ok, err := db.ClaimLease(ctx, "a1", "owner1", time.Minute)
	if err != nil || !ok {
		t.Fatalf("claim1: %v %v", ok, err)
	}
	// second owner cannot claim a live lease
	ok, _ = db.ClaimLease(ctx, "a1", "owner2", time.Minute)
	if ok {
		t.Fatal("owner2 must not claim a live lease")
	}
	// renew by wrong owner fails; by right owner succeeds
	if ok, _ := db.RenewLease(ctx, "a1", "owner2", time.Minute); ok {
		t.Fatal("wrong owner renew should fail")
	}
	if ok, _ := db.RenewLease(ctx, "a1", "owner1", time.Minute); !ok {
		t.Fatal("owner1 renew should succeed")
	}
	// release by wrong owner is a no-op; by right owner clears
	_ = db.ReleaseLease(ctx, "a1", "owner2", true)
	if ok, _ := db.ClaimLease(ctx, "a1", "owner2", time.Minute); ok {
		t.Fatal("wrong owner release should not clear the claim")
	}
	_ = db.ReleaseLease(ctx, "a1", "owner1", true)
	ok, _ = db.ClaimLease(ctx, "a1", "owner2", time.Minute)
	if !ok {
		t.Fatal("owner2 should claim after release")
	}
	// expired claim can be taken over
	_ = db.ExpireClaimForTest(ctx, "a1")
	ok, _ = db.ClaimLease(ctx, "a1", "owner3", time.Minute)
	if !ok {
		t.Fatal("expired claim should be taken over")
	}
}

func TestListClaimedAndResumeAttempts(t *testing.T) {
	ctx := context.Background()
	db := newTestStore(t)
	_, _ = db.CreateAgent(ctx, "a1", "a1", "m", "", true)
	_, _ = db.CreateAgent(ctx, "a2", "a2", "m", "", true)
	_, _ = db.ClaimLease(ctx, "a1", "dead", time.Minute)

	claimed, err := db.ListClaimedAgents(ctx)
	if err != nil || len(claimed) != 1 || claimed[0].AgentID != "a1" {
		t.Fatalf("claimed: %+v %v", claimed, err)
	}
	n, ok, err := db.BumpResumeAttempts(ctx, "a1")
	if err != nil || !ok || n != 1 {
		t.Fatalf("bump1: %d %v %v", n, ok, err)
	}
	n, _, _ = db.BumpResumeAttempts(ctx, "a1")
	if n != 2 {
		t.Fatalf("bump2: %d", n)
	}
	// terminal release resets the budget
	_ = db.ReleaseLease(ctx, "a1", "dead", true)
	if claimed, _ := db.ListClaimedAgents(ctx); len(claimed) != 0 {
		t.Fatalf("claim not cleared: %+v", claimed)
	}
	n, _, _ = db.BumpResumeAttempts(ctx, "a1")
	if n != 1 {
		t.Fatalf("attempts not reset: %d", n)
	}
	// unknown agent
	if _, ok, _ := db.BumpResumeAttempts(ctx, "nope"); ok {
		t.Fatal("unknown agent should not bump")
	}
}

func TestInboxSeenIdempotency(t *testing.T) {
	ctx := context.Background()
	db := newTestStore(t)
	created, err := db.MarkInboxSeen(ctx, "a1", "seq:7")
	if err != nil || !created {
		t.Fatalf("first seen: %v %v", created, err)
	}
	created, _ = db.MarkInboxSeen(ctx, "a1", "seq:7")
	if created {
		t.Fatal("second seen must report duplicate")
	}
	if seen, _ := db.InboxSeen(ctx, "a1", "seq:7"); !seen {
		t.Fatal("InboxSeen should be true")
	}
	if seen, _ := db.InboxSeen(ctx, "a2", "seq:7"); seen {
		t.Fatal("seen is per agent")
	}
}

func TestOutboxTransactionalAndDispatch(t *testing.T) {
	ctx := context.Background()
	db := newTestStore(t)
	_, _ = db.CreateAgent(ctx, "a1", "a1", "m", "", true)
	inv := store.Invocation{CallID: "call-1", AgentID: "a1", ServiceID: "s", ResourceType: "workspace", ResourceID: "w", Method: "exec", Args: []byte(`{}`), Status: "pending"}
	if err := db.CreateInvocation(ctx, inv); err != nil {
		t.Fatal(err)
	}
	// finish + outbox atomically
	ok, err := db.FinishInvocationAndOutbox(ctx, "call-1", "done", []byte(`{"ok":true}`), nil, store.OutboxItem{
		ID: store.OutboxResultID("call-1"), AgentID: "a1", Source: "resource", Kind: "result", Body: `{"call_id":"call-1"}`, CallID: "call-1", DedupKey: "result:call-1",
	})
	if err != nil || !ok {
		t.Fatalf("finish+outbox: %v %v", ok, err)
	}
	// second finish is a no-op (already terminal) and does not duplicate outbox
	ok, _ = db.FinishInvocationAndOutbox(ctx, "call-1", "done", []byte(`{}`), nil, store.OutboxItem{ID: store.OutboxResultID("call-1"), AgentID: "a1"})
	if ok {
		t.Fatal("second finish should be a no-op")
	}
	unsent, _ := db.UnsentOutbox(ctx, 10)
	if len(unsent) != 1 || unsent[0].ID != "result:call-1" {
		t.Fatalf("unsent: %+v", unsent)
	}
	_ = db.MarkOutboxSent(ctx, "result:call-1")
	if unsent, _ := db.UnsentOutbox(ctx, 10); len(unsent) != 0 {
		t.Fatalf("still unsent: %+v", unsent)
	}
}

func TestAppendMessageOnceIdempotent(t *testing.T) {
	ctx := context.Background()
	db := newTestStore(t)
	_, _ = db.CreateAgent(ctx, "a1", "a1", "m", "", true)
	m1, created, err := db.AppendMessageOnce(ctx, store.Message{ID: "im_seq:1", AgentID: "a1", Role: "user", Content: []byte(`{"text":"hi"}`)})
	if err != nil || !created || m1.ID != "im_seq:1" {
		t.Fatalf("first: %+v created=%v err=%v", m1, created, err)
	}
	// redelivery with the same id must not append a second message
	_, created, err = db.AppendMessageOnce(ctx, store.Message{ID: "im_seq:1", AgentID: "a1", Role: "user", Content: []byte(`{"text":"hi"}`)})
	if err != nil || created {
		t.Fatalf("second should not create: created=%v err=%v", created, err)
	}
	msgs, _ := db.Messages(ctx, "a1", 0)
	if len(msgs) != 1 {
		t.Fatalf("messages: %d", len(msgs))
	}
}

// TestRecoverBudgetExhaustedTerminalizes: a claim whose resume budget is spent
// is terminalized (system message + claim cleared), not retried forever.
func TestRecoverBudgetExhaustedTerminalizes(t *testing.T) {
	ctx := context.Background()
	db := newTestStore(t)
	_, _ = db.CreateAgent(ctx, "a1", "a1", "m", "", true)
	_, _ = db.ClaimLease(ctx, "a1", "dead", time.Minute)
	c := New(Config{ResumeMaxAttempts: 2}, db, nil)
	// First two recoveries would bump attempts to 1,2; the third exceeds the budget.
	for i := 0; i < 2; i++ {
		n, ok, err := db.BumpResumeAttempts(ctx, "a1")
		if err != nil || !ok || n != i+1 {
			t.Fatalf("bump %d: %d %v %v", i, n, ok, err)
		}
	}
	// Exhaust via the real recovery path: expire the claim then call recoverOnBoot.
	_ = db.ExpireClaimForTest(ctx, "a1")
	c.recoverOnBoot()
	// Budget (2) exceeded → claim cleared, system message written, no resume.
	claimed, _ := db.ListClaimedAgents(ctx)
	if len(claimed) != 0 {
		t.Fatalf("claim should be cleared after budget exhaustion: %+v", claimed)
	}
	msgs, _ := db.Messages(ctx, "a1", 0)
	if len(msgs) == 0 {
		t.Fatal("expected a system terminal message")
	}
}

// TestEventLogIsSourceOfTruth: messages/reports/usage are projections of
// agent_events; deleting projection rows and re-projecting from the event log
// rebuilds them identically, and a lagging projected_seq is repaired on boot.
func TestEventLogIsSourceOfTruth(t *testing.T) {
	ctx := context.Background()
	db := newTestStore(t)
	_, _ = db.CreateAgent(ctx, "a1", "a1", "m", "", true)

	m1, created, err := db.AppendMessageOnce(ctx, store.Message{ID: "im_seq:1", AgentID: "a1", Role: "user", Content: []byte(`{"text":"hello"}`)})
	if err != nil || !created || m1.ID != "im_seq:1" {
		t.Fatalf("append1: %+v %v %v", m1, created, err)
	}
	if _, err := db.AppendMessage(ctx, store.Message{ID: "m2", AgentID: "a1", Role: "assistant", Content: []byte(`{"text":"hi"}`)}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.AddReport(ctx, "a1", []byte(`{"content":"done"}`)); err != nil {
		t.Fatal(err)
	}
	if err := db.AddUsage(ctx, "a1", 10, 20); err != nil {
		t.Fatal(err)
	}
	ev, pr, _ := db.EventCount(ctx, "a1")
	if ev == 0 || ev != pr {
		t.Fatalf("event/projected seq: %d/%d", ev, pr)
	}
	evs, err := db.Events(ctx, "a1", 0, 100)
	if err != nil || len(evs) != int(ev) {
		t.Fatalf("events: %d %v", len(evs), err)
	}
	// Check types present
	seen := map[string]bool{}
	for _, e := range evs {
		seen[e.Type] = true
	}
	for _, typ := range []string{store.EvMessageAppended, store.EvReportAdded, store.EvUsageAdded} {
		if !seen[typ] {
			t.Fatalf("missing event type %s in %v", typ, seen)
		}
	}
	// Simulate projection corruption: wipe projection tables and rewind
	// projected_seq, then re-project from the event log.
	_, _ = db.ExecForTest(ctx, `DELETE FROM agent_messages WHERE agent_id='a1'`)
	_, _ = db.ExecForTest(ctx, `DELETE FROM reports WHERE agent_id='a1'`)
	_, _ = db.ExecForTest(ctx, `DELETE FROM agent_usage WHERE agent_id='a1'`)
	_, _ = db.ExecForTest(ctx, `UPDATE agents SET projected_seq=0, tip_id='' WHERE id='a1'`)
	n, err := db.ProjectAllPending(ctx)
	if err != nil || n != int(ev) {
		t.Fatalf("reproject: n=%d err=%v", n, err)
	}
	msgs, _ := db.Messages(ctx, "a1", 0)
	if len(msgs) != 2 || msgs[0].ID != "im_seq:1" || msgs[1].ID != "m2" {
		t.Fatalf("rebuilt messages: %+v", msgs)
	}
	reps, _ := db.Reports(ctx, "a1")
	if len(reps) != 1 {
		t.Fatalf("rebuilt reports: %d", len(reps))
	}
	in, out, _ := db.Usage(ctx, "a1")
	if in != 10 || out != 20 {
		t.Fatalf("rebuilt usage: %d/%d", in, out)
	}
	// Re-projecting again is a no-op (idempotent).
	if n, _ := db.ProjectAllPending(ctx); n != 0 {
		t.Fatalf("second reproject applied %d", n)
	}
}
