package core

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/easydev-org/easy-agent-core/arp"
	"github.com/easydev-org/easy-agent-core/internal/store"
)

func readFrames(t *testing.T, url string, dur time.Duration) []streamTestFrame {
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

// TestGlobalEventsAndWebUIUpdate: /v1/events sends a connected handshake with
// the webui build, broadcasts webui-updated when index.html changes, and
// /webui/index.html is served with no-cache while hashed assets are immutable.
func TestGlobalEventsAndWebUIUpdate(t *testing.T) {
	dir := t.TempDir()
	writeIndex := func(body string) {
		if err := os.WriteFile(filepath.Join(dir, "index.html"), []byte(body), 0644); err != nil {
			t.Fatal(err)
		}
	}
	writeIndex(`<html><script src="/webui/assets/index-AAA.js"></script></html>`)
	if err := os.MkdirAll(filepath.Join(dir, "assets"), 0755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(dir, "assets", "index-AAA.js"), []byte("console.log(1)"), 0644)

	db := newTestStore(t)
	c := New(Config{WebUIDir: dir, WebUIPoll: 50 * time.Millisecond}, db, &recordingQueue{})
	ts := httptest.NewServer(c.Handler())
	defer ts.Close()
	go c.watchWebUI()
	defer c.Stop()
	time.Sleep(100 * time.Millisecond)

	// healthz exposes the build hash
	resp, err := http.Get(ts.URL + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	var hz map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&hz)
	resp.Body.Close()
	build1, _ := hz["webui_build"].(string)
	if build1 == "" {
		t.Fatalf("healthz missing webui_build: %v", hz)
	}

	// index.html no-cache; hashed asset immutable
	resp, _ = http.Get(ts.URL + "/webui/")
	if cc := resp.Header.Get("Cache-Control"); !strings.Contains(cc, "no-cache") {
		t.Fatalf("index.html Cache-Control = %q, want no-cache", cc)
	}
	resp.Body.Close()
	resp, _ = http.Get(ts.URL + "/webui/assets/index-AAA.js")
	if cc := resp.Header.Get("Cache-Control"); !strings.Contains(cc, "immutable") {
		t.Fatalf("hashed asset Cache-Control = %q, want immutable", cc)
	}
	resp.Body.Close()

	// Open the global stream in the background, then change index.html.
	type result struct{ frames []streamTestFrame }
	done := make(chan result, 1)
	go func() { done <- result{readFrames(t, ts.URL+"/v1/events", 1500*time.Millisecond)} }()
	time.Sleep(300 * time.Millisecond)
	writeIndex(`<html><script src="/webui/assets/index-BBB.js"></script></html>`)

	// readFrames blocks for 2s; wait for it.
	var frames []streamTestFrame
	select {
	case r := <-done:
		frames = r.frames
	case <-time.After(4 * time.Second):
		t.Fatal("global stream timed out")
	}
	var connectedBuild string
	var updatedBuild string
	for _, f := range frames {
		switch f.Event {
		case "connected":
			connectedBuild, _ = f.Params["build"].(string)
		case "webui-updated":
			updatedBuild, _ = f.Params["build"].(string)
		}
	}
	if connectedBuild != build1 {
		t.Fatalf("connected build = %q, want %q (frames=%v)", connectedBuild, build1, frames)
	}
	if updatedBuild == "" || updatedBuild == build1 {
		t.Fatalf("expected webui-updated with a new build, got %v (frames=%v)", updatedBuild, frames)
	}
}

// TestInvokeResultIsAckAndResultArrivesAsEvent: the invoke tool's own
// tool.result is only the ack (success) or the error reason; the real output
// of an async resource call arrives as a resource-server event message
// (Kind="event", event_type="result") with the built-in envelope fields.
func TestInvokeResultIsAckAndResultArrivesAsEvent(t *testing.T) {
	ctx := context.Background()
	db := newTestStore(t)
	_, _ = db.CreateAgent(ctx, "a1", "a1", "m", "", true)
	q := &recordingQueue{}
	c := New(Config{}, db, q)
	if err := db.CreateInvocation(ctx, store.Invocation{CallID: "call-9", AgentID: "a1", ServiceID: "workspace-res",
		ResourceType: "workspace", ResourceID: "ws-1", Method: "exec", Args: []byte(`{}`), Status: "accepted"}); err != nil {
		t.Fatal(err)
	}
	c.arp = &arpBridge{core: c, verdict: map[string]chan arp.ResultPayload{}}
	// Provider returns a successful Result without Ack (skip-ack path).
	res := `{"type":"result","call_id":"call-9","service_id":"workspace-res","payload":{"ok":true,"result":{"output":"hi","exit_code":0},"role":"user"}}`
	c.arp.handleResult([]byte(res))
	// 1) the waiting invoke tool is released with ack semantics (success)
	select {
	case v := <-c.arp.verdict["call-9"]:
		// channel is deleted after release; this branch should not fire
		t.Fatalf("verdict channel should have been consumed and removed: %+v", v)
	default:
	}
	// 2) invocation terminal state: done, result stored
	inv, err := db.GetInvocation(ctx, "call-9")
	if err != nil || inv.Status != "done" {
		t.Fatalf("invocation: %+v %v", inv, err)
	}
	// 3) the delivered inbox message is an event (not a separate kind=result)
	if len(q.msgs) != 1 || q.msgs[0].Kind != "event" {
		t.Fatalf("published messages: %+v", q.msgs)
	}
	var body map[string]any
	_ = json.Unmarshal(q.msgs[0].Body, &body)
	if body["event_type"] != "result" || body["call_id"] != "call-9" || body["ok"] != true {
		t.Fatalf("event body: %+v", body)
	}
	if body["resource_type"] != "workspace" || body["resource_id"] != "ws-1" || body["service_id"] != "workspace-res" {
		t.Fatalf("built-in fields missing: %+v", body)
	}
	// 4) tool-result status classification: ack ok, errors error
	if toolResultStatus(`{"call_id":"c","accepted":true}`) != "ok" {
		t.Fatal("accepted ack must be ok")
	}
	if toolResultStatus(`{"call_id":"c","ok":false,"error":{"code":"forbidden","message":"no"}}`) != "error" {
		t.Fatal("error JSON must be error")
	}
	if toolResultStatus("todo rejected: bad") != "error" || toolResultStatus("unknown tool x") != "error" {
		t.Fatal("rejected/unknown must be error")
	}
	if toolResultStatus(`{"todos":[],"count":0}`) != "ok" {
		t.Fatal("normal native result must be ok")
	}
}
