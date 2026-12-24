package core

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"time"

	"github.com/easydev-org/easy-agent-core/internal/llm"
	"github.com/easydev-org/easy-agent-core/internal/mq"
	"github.com/easydev-org/easy-agent-core/internal/store"
)

func entry(id, role, text string, toolCalls, toolIn, toolRes int) FoldEntry {
	return FoldEntry{ID: id, Role: role, Text: text, ToolCalls: toolCalls, ToolInput: toolIn, ToolResult: toolRes}
}

func TestEstimateTokensAndThresholds(t *testing.T) {
	// 4 ASCII chars ~ 1 token, CJK ~ 1.5 chars/token.
	if got := EstimateTokens("abcdefgh"); got != 2 {
		t.Fatalf("EstimateTokens(ascii)=%d want 2", got)
	}
	if EstimateTokens("你好世界") <= 0 {
		t.Fatal("cjk estimate must be positive")
	}
	cases := []struct {
		limit, force int
		want         int
		reason       string
	}{
		{2_000_000, 900_000, 900_000, "force"},
		{100_000, 900_000, 90_000, "threshold"},
		{0, 900_000, 900_000, "force"},
		{0, 0, 0, ""},
	}
	for _, c := range cases {
		got, reason := compactThreshold(c.limit, 0, c.force)
		if got != c.want || reason != c.reason {
			t.Errorf("compactThreshold(%d,%d)=%d/%q want %d/%q", c.limit, c.force, got, reason, c.want, c.reason)
		}
	}
	if compactAtFraction(0) != DefaultCompactAtFraction || compactAtFraction(1.5) != 1 {
		t.Fatal("compactAtFraction clamp")
	}
}

func TestSplitScanAndFoldQA(t *testing.T) {
	entries := []FoldEntry{
		entry("u1", "user", "run it", 0, 0, 0),
		entry("a1", "assistant", "done", 5, 500, 50_000),
		entry("u2", "user", "again", 0, 0, 0),
		entry("a2", "assistant", "done", 3, 300, 40_000),
	}
	r := SplitScan(entries, 100, 100)
	if len(r.Folded) == 0 {
		t.Fatal("tool-heavy turn must fold")
	}
	long := strings.Repeat("Z", 500)
	out := FoldQA([]FoldEntry{entry("a1", "assistant", "working", 1, 10, 200)}, map[string][]string{"a1": {long}})
	if !strings.Contains(out, "tool: ") || !strings.Contains(out, "…") || len(out) >= 400 {
		t.Fatalf("snippet not truncated properly: %q", out)
	}
	if strings.Contains(FoldQA([]FoldEntry{entry("a1", "assistant", "plain", 0, 0, 0)}, nil), "tool: ") {
		t.Fatal("empty snippet produced a trace line")
	}
	// checkpoint entries are skipped by the scan
	r2 := SplitScan([]FoldEntry{{ID: "c", Role: CompactionRole, Text: "summary"}, entry("u", "user", "hi", 0, 0, 0)}, 100, 100)
	for _, e := range r2.Tail {
		if e.Role == CompactionRole {
			t.Fatal("checkpoint must not appear in Tail")
		}
	}
}

func newTestCore(t *testing.T) (*Core, *store.Store) {
	t.Helper()
	db, err := store.Open(context.Background(), ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Migrate(context.Background()); err != nil {
		t.Fatal(err)
	}
	return New(Config{}, db, nil), db
}

func TestCompactSessionFoldsOlderTurns(t *testing.T) {
	ctx := context.Background()
	c, db := newTestCore(t)
	_, _ = db.CreateAgent(ctx, "a1", "", "m", "", false)
	_, _ = db.AppendMessage(ctx, store.Message{AgentID: "a1", Role: "user", Content: json.RawMessage(`{"text":"first question"}`)})
	_, _ = db.AppendMessage(ctx, store.Message{AgentID: "a1", Role: "assistant", Content: json.RawMessage(`{"text":"thinking","tool_calls":[{"id":"c1","name":"todo","args":"{}"}]}`)})
	_, _ = db.AppendMessage(ctx, store.Message{AgentID: "a1", Role: "tool", Content: json.RawMessage(`{"tool_call_id":"c1","name":"todo","content":"done"}`)})
	_, _ = db.AppendMessage(ctx, store.Message{AgentID: "a1", Role: "user", Content: json.RawMessage(`{"text":"second question"}`)})

	written, err := c.compactWithBudgets(ctx, "a1", "manual", 1, 100000)
	if err != nil {
		t.Fatal(err)
	}
	if !written {
		t.Fatal("expected a compaction checkpoint")
	}
	tip, _ := db.AgentTip(ctx, "a1")
	m, _ := db.GetMessage(ctx, "a1", tip)
	if m == nil || m.Role != CompactionRole {
		t.Fatalf("tip should be compaction checkpoint, got %+v", m)
	}
	var doc summaryDoc
	if err := json.Unmarshal(m.Content, &doc); err != nil || doc.Summary == "" {
		t.Fatalf("checkpoint must carry summary: %+v", m)
	}
	// Rebuilt context: checkpoint block first, then the verbatim tail only.
	msgs, _ := db.Chain(ctx, "a1", tip, 0, "")
	hist := rebuildChain(msgs)
	if len(hist) == 0 || !strings.Contains(hist[0].Content, "<conversation-checkpoint>") {
		t.Fatalf("rebuilt history must start with checkpoint: %+v", hist)
	}
	for _, mm := range hist[1:] {
		if strings.Contains(mm.Content, "first question") {
			t.Fatalf("folded prefix leaked into rebuilt history: %+v", hist)
		}
	}
	// Empty chain / no foldable prefix is a no-op.
	c2, db2 := newTestCore(t)
	_, _ = db2.CreateAgent(ctx, "e", "", "m", "", false)
	if ok, err := c2.compactWithBudgets(ctx, "e", "manual", 1, 1000); err != nil || ok {
		t.Fatalf("empty chain must be a no-op: ok=%v err=%v", ok, err)
	}
}

func TestChainForkUndoAndWindows(t *testing.T) {
	ctx := context.Background()
	_, db := newTestCore(t)
	_, _ = db.CreateAgent(ctx, "a", "", "m", "", false)
	m1, _ := db.AppendMessage(ctx, store.Message{AgentID: "a", Role: "user", Content: json.RawMessage(`{"text":"one"}`)})
	m2, _ := db.AppendMessage(ctx, store.Message{AgentID: "a", Role: "assistant", Content: json.RawMessage(`{"text":"two"}`)})
	m3, _ := db.AppendMessage(ctx, store.Message{AgentID: "a", Role: "user", Content: json.RawMessage(`{"text":"three"}`)})
	// Undo back to before m3: tip moves to m2, chain still starts at m1.
	if err := db.SetTip(ctx, "a", m2.ID); err != nil {
		t.Fatal(err)
	}
	tip, _ := db.AgentTip(ctx, "a")
	if tip != m2.ID {
		t.Fatalf("tip=%q want %q", tip, m2.ID)
	}
	msgs, _ := db.Messages(ctx, "a", 0)
	if len(msgs) != 2 || msgs[0].ID != m1.ID || msgs[1].ID != m2.ID {
		t.Fatalf("after undo chain=%v", msgs)
	}
	if in, _ := db.IsInChain(ctx, "a", tip, m3.ID); in {
		t.Fatal("undone message must not be in chain")
	}
	// O(1) fork: child shares the chain prefix; messages are not copied.
	forkBase, _ := db.ForkBase(ctx, "a", tip)
	_, err := db.CreateFork(ctx, "b", "", "m", "", false, 0, forkBase)
	if err != nil {
		t.Fatal(err)
	}
	bm, _ := db.Messages(ctx, "b", 0)
	if len(bm) != 2 || bm[0].ID != m1.ID || bm[1].ID != m2.ID {
		t.Fatalf("fork chain=%v", bm)
	}
	// new message on the fork does not touch the parent chain
	_, _ = db.AppendMessage(ctx, store.Message{AgentID: "b", Role: "user", Content: json.RawMessage(`{"text":"fork msg"}`)})
	am, _ := db.Messages(ctx, "a", 0)
	if len(am) != 2 {
		t.Fatalf("parent chain changed by fork: %v", am)
	}
	// ForkBase on a user tip anchors at its parent.
	nb, _ := db.ForkBase(ctx, "a", m3.ID)
	if nb != m2.ID {
		t.Fatalf("ForkBase(user tip)=%q want %q", nb, m2.ID)
	}
	_ = llm.RoleUser
}

func TestSidetalkUsesChainWithoutForkingAgent(t *testing.T) {
	ctx := context.Background()
	c, db := newTestCore(t)
	_, _ = db.CreateAgent(ctx, "a1", "", "m", "", false)
	_, _ = db.AppendMessage(ctx, store.Message{AgentID: "a1", Role: "user", Content: json.RawMessage(`{"text":"hello"}`)})
	_, _ = db.AppendMessage(ctx, store.Message{AgentID: "a1", Role: "assistant", Content: json.RawMessage(`{"text":"hi there"}`)})
	// start a sidetalk without an LLM: it must create a record bound to the
	// agent's current tip and fail cleanly without touching the agent's chain.
	before, _ := db.Messages(ctx, "a1", 0)
	st, err := c.StartSidetalk(ctx, "a1", "what are you doing?", "user")
	if err != nil {
		t.Fatal(err)
	}
	if st.AgentID != "a1" || st.ForkTip != before[len(before)-1].ID {
		t.Fatalf("sidetalk should snapshot the agent tip: %+v", st)
	}
	if done := c.WaitSidetalk(st.ID); done != nil {
		<-done
	}
	got, _ := db.GetSidetalk(ctx, st.ID)
	if got.Status != "failed" {
		t.Fatalf("without llm sidetalk should fail, got %+v", got)
	}
	after, _ := db.Messages(ctx, "a1", 0)
	if len(after) != len(before) {
		t.Fatalf("sidetalk wrote to the agent chain: %d -> %d", len(before), len(after))
	}
	agents, _ := db.AllAgents(ctx)
	if len(agents) != 1 {
		t.Fatalf("sidetalk must not create an agent row: %d agents", len(agents))
	}
}

// sidetalkChecker mirrors the runSidetalk report validation for unit tests.
func TestSidetalkReportToolOnly(t *testing.T) {
	tools := []llm.ToolDef{sidetalkReportTool()}
	if len(tools) != 1 || tools[0].Name != "report" {
		t.Fatalf("sidetalk must expose only report: %+v", tools)
	}
	if got := sidetalkSystemPrompt(store.Agent{ID: "a1"}, sidetalkMaxSteps); !strings.Contains(got, "ONE tool") {
		t.Fatalf("system prompt: %s", got)
	}
}

func TestWatcherIdleGating(t *testing.T) {
	ctx := context.Background()
	c, db := newTestCore(t)
	_, _ = db.CreateAgent(ctx, "w1", "", "m", "", true)
	// goal watcher attached
	w, err := db.CreateWatcher(ctx, store.Watcher{AgentID: "w1", Goal: "ship the feature"})
	if err != nil {
		t.Fatal(err)
	}
	// unfinished todo has HIGHER priority than the goal check
	plan, _ := json.Marshal(todoDoc{Todos: []TodoItem{{Content: "finish tests", Status: "in_progress", Priority: "high"}}})
	_ = db.SetPlan(ctx, "w1", plan)
	a, _ := db.GetAgent(ctx, "w1")
	// no queue in this test core -> publishSystem would nil-panic; set a fake
	// queue that records messages.
	q := &fakeQueue{}
	c.q = q
	if nudge := c.maybeIdleNudges(ctx, a); !nudge {
		t.Fatal("unfinished todo must trigger an idle reminder")
	}
	if len(q.msgs) == 0 || q.msgs[0].Kind != "system" {
		t.Fatalf("expected todo system reminder, got %+v", q.msgs)
	}
	if !strings.Contains(string(q.msgs[0].Body), "idle.todo.reminder") {
		t.Fatalf("expected todo reminder key, got %s", string(q.msgs[0].Body))
	}
	// clear todo -> the goal watcher fires and asks for goal-check
	clear, _ := json.Marshal(todoDoc{Todos: []TodoItem{}})
	_ = db.SetPlan(ctx, "w1", clear)
	q.msgs = nil
	if nudge := c.maybeIdleNudges(ctx, a); !nudge {
		t.Fatal("active watcher must trigger a goal-check nudge")
	}
	if len(q.msgs) == 0 || q.msgs[0].Source != "watcher" || !strings.Contains(string(q.msgs[0].Body), "watcher.goal_check") {
		t.Fatalf("expected watcher goal-check message, got %+v", q.msgs)
	}
	// goal-check achieved=false -> watcher stays active, sends missing
	res, _ := c.handleGoalCheck(ctx, "w1", map[string]any{"achieved": false, "reason": "not yet", "missing": "branch B"})
	if !strings.Contains(res, "branch B") {
		t.Fatalf("goal-check not_done: %s", res)
	}
	got, _ := db.GetWatcher(ctx, w.ID)
	if got.Status != "active" || got.Attempts != 1 || got.Missing != "branch B" {
		t.Fatalf("watcher after not_done: %+v", got)
	}
	// goal-check achieved=true -> watcher achieved/released
	res, _ = c.handleGoalCheck(ctx, "w1", map[string]any{"achieved": true, "reason": "all done"})
	if !strings.Contains(res, "released") {
		t.Fatalf("goal-check done: %s", res)
	}
	got, _ = db.GetWatcher(ctx, w.ID)
	if got.Status != "achieved" {
		t.Fatalf("watcher after done: %+v", got)
	}
	// achieved watcher no longer triggers; no todo -> agent may go idle
	q.msgs = nil
	if nudge := c.maybeIdleNudges(ctx, a); nudge {
		t.Fatal("achieved watcher must not nudge")
	}
}

func TestInFlightInvokeMeansWaiting(t *testing.T) {
	ctx := context.Background()
	c, db := newTestCore(t)
	_, _ = db.CreateAgent(ctx, "wait1", "", "m", "", true)
	_ = db.CreateInvocation(ctx, store.Invocation{CallID: "c1", AgentID: "wait1", ServiceID: "s", ResourceType: "browser", ResourceID: "b1", Method: "evaluate", Status: "accepted"})
	q := &fakeQueue{}
	c.q = q
	a, _ := db.GetAgent(ctx, "wait1")
	_ = db.SetPlan(ctx, "wait1", json.RawMessage(`{"todos":[{"content":"x","status":"pending","priority":"high"}]}`))
	if nudge := c.maybeIdleNudges(ctx, a); nudge {
		t.Fatal("in-flight invoke means waiting, not idle: no nudges")
	}
	if len(q.msgs) != 0 {
		t.Fatalf("expected no messages while waiting, got %+v", q.msgs)
	}
	if n, _ := db.InFlightInvocations(ctx, "wait1"); n != 1 {
		t.Fatalf("in-flight count = %d, want 1", n)
	}
	_, _ = db.FinishInvocation(ctx, "c1", "done", json.RawMessage(`{}`), nil)
	if n, _ := db.InFlightInvocations(ctx, "wait1"); n != 0 {
		t.Fatalf("in-flight count after finish = %d, want 0", n)
	}
}

type fakeQueue struct {
	msgs []mq.Message
}

func (q *fakeQueue) Publish(_ context.Context, m mq.Message) error {
	q.msgs = append(q.msgs, m)
	return nil
}
func (q *fakeQueue) Fetch(context.Context, string, int, time.Duration) ([]mq.Message, error) {
	return nil, nil
}
func (q *fakeQueue) Pending(context.Context, string) (uint64, error) { return 0, nil }
func (q *fakeQueue) Claim(context.Context, string, string, time.Duration) (bool, error) {
	return true, nil
}
func (q *fakeQueue) Renew(context.Context, string, string, time.Duration) (bool, error) {
	return true, nil
}
func (q *fakeQueue) Release(context.Context, string, string) error { return nil }
func (q *fakeQueue) Wake(context.Context, string) error            { return nil }
func (q *fakeQueue) SubscribeWake() <-chan string                  { return nil }
func (q *fakeQueue) Ping(context.Context) error                    { return nil }
func (q *fakeQueue) Close()                                        {}
func (q *fakeQueue) Conn() interface{}                             { return nil }

func TestPeriodicReminders(t *testing.T) {
	ctx := context.Background()
	c, db := newTestCore(t)
	_, _ = db.CreateAgent(ctx, "p1", "", "m", "", true)
	_ = db.SetLanguage(ctx, "p1", "zh")
	_ = db.SetPlan(ctx, "p1", json.RawMessage(`{"todos":[{"content":"x","status":"in_progress","priority":"high"}]}`))
	_ = db.SetTodoUpdated(ctx, "p1", 0)
	_ = db.AddUsage(ctx, "p1", 1000, 100)
	// age the todo mark past the threshold
	_, _ = db.DBExecForTest(ctx, `UPDATE agents SET todo_updated_at='2000-01-01 00:00:00', last_report_at='2000-01-01 00:00:00' WHERE id='p1'`)
	q := &fakeQueue{}
	c.q = q
	hist := c.checkPeriodicReminders(ctx, "p1", nil)
	if len(hist) != 2 || !strings.Contains(hist[0].Content, "todo") || !strings.Contains(hist[1].Content, "stage-report") {
		t.Fatalf("expected stale todo + report reminders, got %+v", hist)
	}
	// second call within cooldown: no duplicates
	hist2 := c.checkPeriodicReminders(ctx, "p1", nil)
	if len(hist2) != 0 {
		t.Fatalf("expected no duplicate reminders within cooldown, got %+v", hist2)
	}
	if len(q.msgs) != 2 {
		t.Fatalf("expected 2 published system reminders, got %d", len(q.msgs))
	}
	// token-based stale todo: huge token delta since the todo mark
	c2, db2 := newTestCore(t)
	_, _ = db2.CreateAgent(ctx, "p2", "", "m", "", true)
	_ = db2.SetPlan(ctx, "p2", json.RawMessage(`{"todos":[{"content":"x","status":"pending","priority":"high"}]}`))
	_ = db2.SetTodoUpdated(ctx, "p2", 0)
	_ = db2.SetLastReportAt(ctx, "p2")
	_ = db2.AddUsage(ctx, "p2", 2_000_000, 1_100_000)
	q2 := &fakeQueue{}
	c2.q = q2
	h := c2.checkPeriodicReminders(ctx, "p2", nil)
	if len(h) != 1 || !strings.Contains(h[0].Content, "todo") {
		t.Fatalf("expected token-based stale todo reminder, got %+v", h)
	}
}
