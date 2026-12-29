package core

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// Global event stream (GET /v1/events): notifications that are not bound to
// one agent. Currently:
//
//	connected       {build}   first frame on every SSE connection
//	webui-updated   {build}   the served webui dist/index.html changed (a new
//	                          frontend build was dropped in); clients reload
//	                          (or prompt) so they do not keep running stale JS
//
// Like the per-agent stream, these frames are ephemeral (live-only, no event
// log): a page that was already open is the only thing that needs them, and a
// reloaded page reads the new build from index.html.
//
// The core watches WEBUI_DIR/index.html (hash of its bytes, polled) so a
// frontend update works whether the dist directory is replaced by the
// launcher, a catalog install, or a manual copy. No launcher callback needed.

type globalHub struct {
	mu   sync.Mutex
	subs map[int64]chan streamFrame
	next int64
}

func newGlobalHub() *globalHub {
	return &globalHub{subs: map[int64]chan streamFrame{}}
}

func (h *globalHub) subscribe() (<-chan streamFrame, func()) {
	h.mu.Lock()
	defer h.mu.Unlock()
	id := h.next
	h.next++
	ch := make(chan streamFrame, 32)
	h.subs[id] = ch
	return ch, func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		delete(h.subs, id)
	}
}

func (h *globalHub) publish(f streamFrame) {
	if f.At == 0 {
		f.At = time.Now().UnixMilli()
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, ch := range h.subs {
		select {
		case ch <- f:
		default:
		}
	}
}

func (c *Core) emitGlobal(name string, params map[string]any) {
	if c.global == nil {
		return
	}
	if params == nil {
		params = map[string]any{}
	}
	c.global.publish(streamFrame{Event: name, Params: params})
}

// webuiBuildHash returns the sha256 (first 16 hex chars) of index.html in dir,
// or "" when there is no webui directory.
func webuiBuildHash(dir string) string {
	if dir == "" {
		return ""
	}
	b, err := os.ReadFile(filepath.Join(dir, "index.html"))
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:8])
}

// watchWebUI polls WEBUI_DIR/index.html and broadcasts webui-updated when the
// build changes. The first observed hash is recorded silently (clients already
// loaded it).
func (c *Core) watchWebUI() {
	dir := c.cfg.WebUIDir
	if dir == "" {
		dir = os.Getenv("WEBUI_DIR")
	}
	if dir == "" {
		return
	}
	last := webuiBuildHash(dir)
	interval := c.cfg.WebUIPoll
	if interval <= 0 {
		interval = 3 * time.Second
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-t.C:
			cur := webuiBuildHash(dir)
			if cur == "" || cur == last {
				continue
			}
			last = cur
			c.emitGlobal("webui-updated", map[string]any{"build": cur})
		}
	}
}

// handleGlobalEvents serves GET /v1/events as Server-Sent Events: a `connected`
// frame carrying the current webui build, then live global notifications.
func (c *Core) handleGlobalEvents(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, 405, map[string]any{"error": "GET only"})
		return
	}
	fl, ok := w.(http.Flusher)
	if !ok {
		writeJSON(w, 500, map[string]any{"error": "streaming unsupported"})
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)

	live, cancel := c.global.subscribe()
	defer cancel()

	writeFrame := func(f streamFrame) error {
		b, err := json.Marshal(f)
		if err != nil {
			return err
		}
		if _, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", f.Event, b); err != nil {
			return err
		}
		fl.Flush()
		return nil
	}
	// Handshake frame (opencode's server.connected): tells the client the stream
	// is open and which frontend build the server is serving.
	if err := writeFrame(streamFrame{Event: "connected", Params: map[string]any{"build": c.webuiBuild()}, At: time.Now().UnixMilli()}); err != nil {
		return
	}

	keep := time.NewTicker(15 * time.Second)
	defer keep.Stop()
	ctx := r.Context()
	for {
		select {
		case <-ctx.Done():
			return
		case <-keep.C:
			if _, err := fmt.Fprint(w, ": keepalive\n\n"); err != nil {
				return
			}
			fl.Flush()
		case f := <-live:
			if err := writeFrame(f); err != nil {
				return
			}
		}
	}
}

// webuiBuild returns the current webui build hash ("" when no webui is served).
func (c *Core) webuiBuild() string {
	dir := c.cfg.WebUIDir
	if dir == "" {
		dir = os.Getenv("WEBUI_DIR")
	}
	return webuiBuildHash(dir)
}

// handleWebUI serves the webui dist directory at /webui/. index.html (and the
// extensionless directory request) is sent with Cache-Control: no-cache so a
// browser never pins an old build's asset references; hashed assets are
// immutable and can be cached long-term.
func (c *Core) handleWebUI(w http.ResponseWriter, r *http.Request) {
	dir := c.cfg.WebUIDir
	if dir == "" {
		dir = os.Getenv("WEBUI_DIR")
	}
	if dir == "" {
		http.NotFound(w, r)
		return
	}
	rel := strings.TrimPrefix(r.URL.Path, "/webui/")
	if rel == "" {
		rel = "index.html"
	}
	r2 := r.Clone(r.Context())
	r2.URL.Path = "/" + rel
	if rel == "index.html" {
		w.Header().Set("Cache-Control", "no-cache, no-store, must-revalidate")
		w.Header().Set("Pragma", "no-cache")
		w.Header().Set("Expires", "0")
	} else if strings.Contains(rel, "-") && (strings.HasSuffix(rel, ".js") || strings.HasSuffix(rel, ".css")) {
		// Vite hashed asset: content-addressed, safe to cache forever.
		w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
	}
	http.FileServer(http.Dir(dir)).ServeHTTP(w, r2)
}
