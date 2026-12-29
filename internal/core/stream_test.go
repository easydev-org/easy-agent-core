package core

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/easydev-org/easy-agent-core/internal/mq"
	"github.com/easydev-org/easy-agent-core/internal/store"
)

// recordingQueue is a minimal in-memory Queue: Fetch returns the scripted
// messages once (like a JetStream pull consumer) and Publish records outbound
// messages.
type recordingQueue struct {
	msgs    []mq.Message
	fetched bool
}

func (q *recordingQueue) Publish(_ context.Context, m mq.Message) error {
	q.msgs = append(q.msgs, m)
	return nil
}
func (q *recordingQueue) Fetch(_ context.Context, _ string, _ int, _ time.Duration) ([]mq.Message, error) {
	if q.fetched {
		return nil, nil
	}
	q.fetched = true
	return q.msgs, nil
}
func (q *recordingQueue) Pending(context.Context, string) (uint64, error) { return 0, nil }
func (q *recordingQueue) Claim(context.Context, string, string, time.Duration) (bool, error) {
	return true, nil
}
func (q *recordingQueue) Renew(context.Context, string, string, time.Duration) (bool, error) {
	return true, nil
}
func (q *recordingQueue) Release(context.Context, string, string) error { return nil }
func (q *recordingQueue) Wake(context.Context, string) error            { return nil }
func (q *recordingQueue) SubscribeWake() <-chan string                  { return nil }
func (q *recordingQueue) Ping(context.Context) error                    { return nil }
func (q *recordingQueue) Close()                                        {}

// fakeLLM serves one scripted v4 SSE response per request.
func fakeLLM(t *testing.T, scripts [][]string) *httptest.Server {
	t.Helper()
	i := 0
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if i >= len(scripts) {
			http.Error(w, "no script", 500)
			return
		}
		frames := scripts[i]
		i++
		w.Header().Set("content-type", "text/event-stream")
		fl, _ := w.(http.Flusher)
		for _, f := range frames {
			fmt.Fprintf(w, "data: %s\n\n", f)
			if fl != nil {
				fl.Flush()
			}
			time.Sleep(5 * time.Millisecond)
		}
	}))
}

func v4TextDelta(text string) string {
	return fmt.Sprintf(`{"type":"text-delta","delta":%q}`, text)
}
func v4ReasoningDelta(text string) string {
	return fmt.Sprintf(`{"type":"reasoning-delta","delta":%q}`, text)
}
func v4ToolCall(id, name string, input map[string]any) string {
	b, _ := json.Marshal(input)
	return fmt.Sprintf(`{"type":"tool-call","toolCallId":%q,"toolName":%q,"input":%s}`, id, name, b)
}
func v4Finish() string {
	return `{"type":"finish","finishReason":{"unified":"tool-calls","raw":"tool-calls"},"usage":{"inputTokens":{"total":3},"outputTokens":{"total":4}}}`
}

// TestStreamProtocol: SSE delivers live ephemeral frames (text-delta,
// reasoning-delta, tool-call, tool-result, finish-step, status busy/idle,
// turn-complete) and durable frames projected from the event log
// (message-added, report-added, usage-updated) with seq; ephemeral frames carry
// no seq and are not persisted; a reconnect with `since=<seq>` replays only
// durable events after that seq (no token deltas).
func TestStreamProtocol(t *testing.T) {
	ctx := context.Background()
	scripts := [][]string{
		{v4ReasoningDelta("thinking"), v4TextDelta("hel"), v4TextDelta("lo"), v4ToolCall("tc1", "final-report", map[string]any{"content": "all done", "status": "done"}), v4Finish()},
	}
	srv := fakeLLM(t, scripts)
	defer srv.Close()

	db := newTestStore(t)
	_, _ = db.CreateAgent(ctx, "a1", "a1", "mock", "", true)
	q := &recordingQueue{msgs: []mq.Message{{AgentID: "a1", Source: "user", Kind: "message", Body: json.RawMessage(`{"text":"hi"}`)}}}
	c := New(Config{LLMBaseURL: srv.URL, Model: "mock"}, db, q)
	c.startEventListener()
	ts := httptest.NewServer(c.Handler())
	defer ts.Close()

	// Connect the SSE watcher before the turn starts.
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, ts.URL+"/v1/agents/a1/events", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if ct := resp.Header.Get("Content-Type"); !strings.Contains(ct, "text/event-stream") {
		t.Fatalf("content-type = %q", ct)
	}
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	frames := make(chan streamTestFrame, 256)
	go func() {
		for sc.Scan() {
			line := sc.Text()
			if !strings.HasPrefix(line, "data: ") {
				continue
			}
			var f streamTestFrame
			if json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &f) == nil {
				frames <- f
			}
		}
	}()

	// Run the turn in the background.
	go c.runAgent("a1")

	collect := func(until string) []streamTestFrame {
		t.Helper()
		var out []streamTestFrame
		deadline := time.After(10 * time.Second)
		for {
			select {
			case f := <-frames:
				out = append(out, f)
				if f.Event == until {
					if until != "status" || f.Params["type"] == "idle" {
						return out
					}
				}
			case <-deadline:
				t.Fatalf("timeout waiting for %q; got %v", until, frameEvents(out))
			}
		}
	}
	got := collect("status")
	if got[len(got)-1].Params["type"] != "idle" {
		t.Fatalf("last frame should be status idle: %+v", got[len(got)-1])
	}
	// status busy/idle are now durable projections of execution.started/ended.
	for _, f := range got {
		if f.Event == "status" && f.Seq == 0 {
			t.Fatalf("status is a durable projection (execution events) and must carry seq: %+v", f)
		}
	}
	seen := map[string]int{}
	var maxDurable int64
	for _, f := range got {
		seen[f.Event]++
		if f.Seq > 0 {
			if f.Seq > maxDurable {
				maxDurable = f.Seq
			}
			if f.Event == "text-delta" || f.Event == "reasoning-delta" || f.Event == "tool-input-delta" {
				t.Fatalf("delta frame must be ephemeral (no seq): %+v", f)
			}
		}
	}
	for _, name := range []string{"status", "start-step", "reasoning-delta", "text-delta", "tool-call", "tool-result", "finish-step", "message-added", "report-added", "usage-updated"} {
		if seen[name] == 0 {
			t.Errorf("missing live frame %q; got %v", name, frameEvents(got))
		}
	}
	if maxDurable == 0 {
		t.Fatalf("expected durable frames with seq: %v", frameEvents(got))
	}
	// Text deltas must NOT be in the durable event log; the finished message must.
	evs, _ := db.Events(ctx, "a1", 0, 1000)
	for _, ev := range evs {
		if strings.Contains(string(ev.Data), `"hel"`) {
			t.Fatalf("token delta leaked into durable event log: %+v", ev)
		}
	}
	if len(evs) < 3 {
		t.Fatalf("expected durable events (user msg, assistant msg, tool msg, report, usage), got %d", len(evs))
	}

	// Durable projections of the new events are present with seq.
	seqEvents := map[string]int{}
	for _, f := range got {
		if f.Seq > 0 {
			seqEvents[f.Event]++
		}
	}
	for _, name := range []string{"status", "start-step", "finish-step", "tool-call", "tool-result", "usage-updated", "report-added"} {
		if seqEvents[name] == 0 {
			t.Errorf("expected durable %q frame with seq, got %v", name, seqEvents)
		}
	}

	// Reconnect with since=maxDurable-2: only durable events after the anchor
	// are replayed, never token deltas.
	rf := readSSE(t, fmt.Sprintf("%s/v1/agents/a1/events?since=%d", ts.URL, maxDurable-2), 300*time.Millisecond)
	replayed := map[string]int{}
	for _, f := range rf {
		replayed[f.Event]++
		if f.Event == "text-delta" || f.Event == "reasoning-delta" {
			t.Fatalf("replay must not contain ephemeral deltas: %+v", f)
		}
		if f.Seq > 0 && f.Seq <= maxDurable-2 {
			t.Fatalf("replay returned seq %d <= anchor %d", f.Seq, maxDurable-2)
		}
	}
	if replayed["message-added"] == 0 && replayed["report-added"] == 0 {
		t.Fatalf("expected durable replay after anchor, got %v", replayed)
	}

	// since_msg fallback: anchor at the user message id -> replays from its event.
	msgs, _ := db.Messages(ctx, "a1", 0)
	if len(msgs) == 0 {
		t.Fatal("no messages")
	}
	sf := readSSE(t, fmt.Sprintf("%s/v1/agents/a1/events?since_msg=%s", ts.URL, msgs[0].ID), 300*time.Millisecond)
	sawAssistant := false
	for _, f := range sf {
		if f.Event == "message-added" && f.Params["message_id"] != msgs[0].ID {
			sawAssistant = true
		}
	}
	if !sawAssistant {
		t.Fatalf("since_msg replay should include later message-added frames, got %v", frameEvents(sf))
	}
}

func readSSE(t *testing.T, url string, dur time.Duration) []streamTestFrame {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), dur)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	var out []streamTestFrame
	for sc.Scan() {
		line := sc.Text()
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		var f streamTestFrame
		if json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &f) == nil {
			out = append(out, f)
		}
	}
	return out
}

type streamTestFrame struct {
	Event  string         `json:"event"`
	Seq    int64          `json:"seq"`
	At     int64          `json:"at"`
	Params map[string]any `json:"params"`
}

func frameEvents(fs []streamTestFrame) []string {
	out := make([]string, 0, len(fs))
	for _, f := range fs {
		out = append(out, f.Event)
	}
	return out
}

// TestDurableEventsFullSet: one tool-using turn writes the full minimal durable
// event set (execution, step, tool, message, report, usage, todo, synthetic,
// compacted) and every projection table can be wiped and rebuilt from the log.
func TestDurableEventsFullSet(t *testing.T) {
	ctx := context.Background()
	scripts := [][]string{
		{v4TextDelta("working"), v4ToolCall("tc-todo", "todo", map[string]any{"action": "set", "todos": []any{map[string]any{"content": "do it", "status": "pending"}}}), v4Finish()},
		{v4ToolCall("tc-report", "final-report", map[string]any{"content": "done", "status": "done"}), v4Finish()},
	}
	srv := fakeLLM(t, scripts)
	defer srv.Close()
	db := newTestStore(t)
	_, _ = db.CreateAgent(ctx, "a1", "a1", "mock", "", true)
	q := &recordingQueue{msgs: []mq.Message{{AgentID: "a1", Source: "user", Kind: "message", Body: json.RawMessage(`{"text":"go"}`)}}}
	c := New(Config{LLMBaseURL: srv.URL, Model: "mock"}, db, q)
	c.startEventListener()
	// one synthetic message before the turn
	if _, _, err := db.AppendSynthetic(ctx, store.Message{ID: "syn1", AgentID: "a1", Role: "system", Content: []byte(`{"text":"note","system":true}`)}); err != nil {
		t.Fatal(err)
	}
	c.runAgent("a1")

	evs, err := db.Events(ctx, "a1", 0, 1000)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]int{}
	for _, ev := range evs {
		seen[ev.Type]++
	}
	for _, typ := range []string{
		store.EvSynthetic, store.EvExecutionStarted, store.EvExecutionEnded,
		store.EvStepStarted, store.EvStepEnded, store.EvToolCalled, store.EvToolResult,
		store.EvMessageAppended, store.EvReportAdded, store.EvUsageAdded, store.EvTodoSet,
	} {
		if seen[typ] == 0 {
			t.Errorf("missing durable event %q; got %v", typ, seen)
		}
	}
	if seen[store.EvToolCalled] < 2 || seen[store.EvToolResult] < 2 {
		t.Errorf("expected 2 tool called/result pairs, got called=%d result=%d", seen[store.EvToolCalled], seen[store.EvToolResult])
	}
	// One assistant message per step (no duplicate per tool call): the todo step
	// has 1 tool call; the report step 1 tool call.
	msgs, _ := db.Messages(ctx, "a1", 0)
	stepMsgs := 0
	for _, m := range msgs {
		if strings.HasPrefix(m.ID, "step_") {
			stepMsgs++
		}
	}
	if stepMsgs != 2 {
		t.Errorf("expected 2 step assistant messages (one per step), got %d", stepMsgs)
	}
	// no duplicate message ids in the chain
	ids := map[string]bool{}
	for _, m := range msgs {
		if ids[m.ID] {
			t.Errorf("duplicate message id %s", m.ID)
		}
		ids[m.ID] = true
	}
	// Projection tables: wipe them all and rebuild from the event log.
	ev, pr, _ := db.EventCount(ctx, "a1")
	if ev != pr {
		t.Fatalf("event/projected seq mismatch: %d/%d", ev, pr)
	}
	_, _ = db.ExecForTest(ctx, `DELETE FROM agent_messages WHERE agent_id='a1'`)
	_, _ = db.ExecForTest(ctx, `DELETE FROM reports WHERE agent_id='a1'`)
	_, _ = db.ExecForTest(ctx, `DELETE FROM agent_usage WHERE agent_id='a1'`)
	_, _ = db.ExecForTest(ctx, `DELETE FROM plans WHERE agent_id='a1'`)
	_, _ = db.ExecForTest(ctx, `DELETE FROM agent_executions WHERE agent_id='a1'`)
	_, _ = db.ExecForTest(ctx, `DELETE FROM agent_steps WHERE agent_id='a1'`)
	_, _ = db.ExecForTest(ctx, `DELETE FROM agent_tool_calls WHERE agent_id='a1'`)
	_, _ = db.ExecForTest(ctx, `UPDATE agents SET projected_seq=0, tip_id='' WHERE id='a1'`)
	n, err := db.ProjectAllPending(ctx)
	if err != nil || n != int(ev) {
		t.Fatalf("reproject: n=%d err=%v", n, err)
	}
	msgs2, _ := db.Messages(ctx, "a1", 0)
	if len(msgs2) != len(msgs) {
		t.Fatalf("rebuilt messages %d != %d", len(msgs2), len(msgs))
	}
	var execN, stepN, toolN, planN int
	_ = db.QueryRowForTest(ctx, `SELECT COUNT(*) FROM agent_executions WHERE agent_id='a1'`, &execN)
	_ = db.QueryRowForTest(ctx, `SELECT COUNT(*) FROM agent_steps WHERE agent_id='a1'`, &stepN)
	_ = db.QueryRowForTest(ctx, `SELECT COUNT(*) FROM agent_tool_calls WHERE agent_id='a1'`, &toolN)
	_ = db.QueryRowForTest(ctx, `SELECT COUNT(*) FROM plans WHERE agent_id='a1'`, &planN)
	if execN != 1 || stepN != 2 || toolN != 2 || planN != 1 {
		t.Fatalf("rebuilt projections exec=%d step=%d tool=%d plan=%d", execN, stepN, toolN, planN)
	}
	if n, _ := db.ProjectAllPending(ctx); n != 0 {
		t.Fatalf("second reproject applied %d", n)
	}
}
