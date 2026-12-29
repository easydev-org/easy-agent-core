package core

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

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

// TestToolProgressFrame: an ARP progress envelope for an invocation is
// forwarded to the owning agent's stream as an ephemeral tool-progress frame.
func TestToolProgressFrame(t *testing.T) {
	ctx := context.Background()
	db := newTestStore(t)
	_, _ = db.CreateAgent(ctx, "a1", "a1", "m", "", true)
	c := New(Config{}, db, &recordingQueue{})
	if err := db.CreateInvocation(ctx, storeInvocation("call-1", "a1")); err != nil {
		t.Fatal(err)
	}
	ch, cancel := c.hub.subscribe("a1")
	defer cancel()
	env := fmt.Sprintf(`{"type":"progress","call_id":"call-1","service_id":"workspace-res","payload":{"percent":42,"message":"halfway"}}`)
	c.arp = &arpBridge{core: c}
	c.arp.handleProgress([]byte(env))
	select {
	case f := <-ch:
		if f.Event != "tool-progress" || f.Seq != 0 {
			t.Fatalf("unexpected frame: %+v", f)
		}
		if f.Params["call_id"] != "call-1" || f.Params["percent"] != 42 || f.Params["message"] != "halfway" {
			t.Fatalf("unexpected params: %+v", f.Params)
		}
	case <-time.After(time.Second):
		t.Fatal("no tool-progress frame")
	}
}

func storeInvocation(callID, agentID string) store.Invocation {
	return store.Invocation{CallID: callID, AgentID: agentID, ServiceID: "workspace-res",
		ResourceType: "workspace", ResourceID: "ws-1", Method: "exec", Args: []byte(`{}`), Status: "accepted"}
}
