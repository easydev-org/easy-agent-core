package core

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/easydev-org/easy-agent-core/internal/store"
)

// Streaming UI protocol (same model as the legacy easyagent WatchSession).
//
// Two kinds of frames share one ordered stream per agent:
//
//   - DURABLE frames are projections of the append-only event log
//     (agent_events): message-added, chain-changed, report-added, usage-updated.
//     They carry the event's `seq`; a client resumes with `since=<seq>` (or
//     `since_msg=<message_id>` after a page refresh) and the server replays
//     the missing events from the log before following live.
//   - EPHEMERAL frames (status, start-step, text-delta, reasoning-delta,
//     tool-call, tool-result, tool-error, finish-step, error, retry, compacted,
//     turn-complete) are live-only: they carry no seq, are never written to
//     the event log, and only reach clients connected right now. The finished
//     message is persisted as a durable event, so a reconnecting client reads
//     the final state from the log instead of replaying token deltas.
//
// The hub is in-process (one core serves both the turn and the watcher); the
// durable half lives in SQLite, so a missed live notification is repaired by
// replaying agent_events.

// streamFrame is one frame on the SSE stream.
type streamFrame struct {
	Event  string         `json:"event"`
	Params map[string]any `json:"params"`
	// Seq is the durable event-log sequence (0 for ephemeral frames).
	Seq int64 `json:"seq,omitempty"`
	// At is Unix milliseconds when the frame was produced.
	At int64 `json:"at,omitempty"`
}

type eventHub struct {
	mu   sync.Mutex
	subs map[string]map[int64]chan streamFrame
	next int64
}

func newEventHub() *eventHub {
	return &eventHub{subs: map[string]map[int64]chan streamFrame{}}
}

// subscribe returns a channel of live frames for one agent + cancel.
func (h *eventHub) subscribe(agentID string) (<-chan streamFrame, func()) {
	h.mu.Lock()
	defer h.mu.Unlock()
	id := h.next
	h.next++
	ch := make(chan streamFrame, 128)
	if h.subs[agentID] == nil {
		h.subs[agentID] = map[int64]chan streamFrame{}
	}
	h.subs[agentID][id] = ch
	return ch, func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		if m := h.subs[agentID]; m != nil {
			delete(m, id)
			if len(m) == 0 {
				delete(h.subs, agentID)
			}
		}
	}
}

// publish fans a frame out to live subscribers (non-blocking: a slow client
// drops frames, matching a best-effort live stream; the durable log is the
// recovery path).
func (h *eventHub) publish(agentID string, f streamFrame) {
	if f.At == 0 {
		f.At = time.Now().UnixMilli()
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, ch := range h.subs[agentID] {
		select {
		case ch <- f:
		default:
		}
	}
}

// emitEphemeral publishes a live-only frame on an agent's stream.
func (c *Core) emitEphemeral(agentID, name string, params map[string]any) {
	if c.hub == nil {
		return
	}
	if params == nil {
		params = map[string]any{}
	}
	c.hub.publish(agentID, streamFrame{Event: name, Params: params})
}

// eventToFrame maps one durable event-log row to its UI frame. Returns false
// for event types with no client projection.
func eventToFrame(ev store.Event) (streamFrame, bool) {
	at := time.Now().UnixMilli()
	var p map[string]any
	_ = json.Unmarshal(ev.Data, &p)
	if p == nil {
		p = map[string]any{}
	}
	p["event_seq"] = ev.Seq
	switch ev.Type {
	case store.EvMessageAppended:
		p["message_id"] = p["id"]
		p["streaming"] = false
		return streamFrame{Event: "message-added", Params: p, Seq: ev.Seq, At: at}, true
	case store.EvSynthetic:
		p["message_id"] = p["id"]
		p["role"] = "system"
		p["streaming"] = false
		return streamFrame{Event: "message-added", Params: p, Seq: ev.Seq, At: at}, true
	case store.EvTipSet:
		return streamFrame{Event: "chain-changed", Params: p, Seq: ev.Seq, At: at}, true
	case store.EvReportAdded:
		return streamFrame{Event: "report-added", Params: p, Seq: ev.Seq, At: at}, true
	case store.EvUsageAdded:
		return streamFrame{Event: "usage-updated", Params: p, Seq: ev.Seq, At: at}, true
	case store.EvExecutionStarted:
		return streamFrame{Event: "status", Params: map[string]any{"type": "busy", "run_id": p["run_id"], "event_seq": ev.Seq}, Seq: ev.Seq, At: at}, true
	case store.EvExecutionEnded:
		params := map[string]any{"type": "idle", "run_id": p["run_id"], "reason": p["reason"], "activity": p["activity"], "event_seq": ev.Seq}
		if p["error"] != nil {
			params["error"] = p["error"]
		}
		return streamFrame{Event: "status", Params: params, Seq: ev.Seq, At: at}, true
	case store.EvStepStarted:
		return streamFrame{Event: "start-step", Params: p, Seq: ev.Seq, At: at}, true
	case store.EvStepEnded:
		return streamFrame{Event: "finish-step", Params: p, Seq: ev.Seq, At: at}, true
	case store.EvToolCalled:
		p["toolCallId"] = p["call_id"]
		p["toolName"] = p["name"]
		p["input"] = p["args"]
		return streamFrame{Event: "tool-call", Params: p, Seq: ev.Seq, At: at}, true
	case store.EvToolResult:
		p["toolCallId"] = p["call_id"]
		p["toolName"] = p["name"]
		p["output"] = map[string]any{"content": p["content"]}
		return streamFrame{Event: "tool-result", Params: p, Seq: ev.Seq, At: at}, true
	case store.EvCompacted:
		return streamFrame{Event: "compacted", Params: p, Seq: ev.Seq, At: at}, true
	case store.EvTodoSet:
		return streamFrame{Event: "todo-updated", Params: p, Seq: ev.Seq, At: at}, true
	default:
		return streamFrame{}, false
	}
}

// handleEvents serves GET /v1/agents/{id}/events as Server-Sent Events.
//
// Query parameters:
//
//	since=<seq>        replay durable events with seq > since, then follow live
//	since_msg=<msgID>  fallback anchor for a page refresh: replay from the
//	                   event that appended that message (ignored when since > 0)
//
// Each SSE frame is `event: <name>` + `data: <json streamFrame>`.
func (c *Core) handleEvents(w http.ResponseWriter, r *http.Request, agentID string) {
	if r.Method != http.MethodGet {
		writeJSON(w, 405, map[string]any{"error": "GET only"})
		return
	}
	if _, err := c.db.GetAgent(r.Context(), agentID); err != nil {
		writeJSON(w, 404, map[string]any{"error": "agent not found"})
		return
	}
	fl, ok := w.(http.Flusher)
	if !ok {
		writeJSON(w, 500, map[string]any{"error": "streaming unsupported"})
		return
	}
	var since int64
	if v := r.URL.Query().Get("since"); v != "" {
		since, _ = strconv.ParseInt(v, 10, 64)
	}
	if since == 0 {
		if mid := r.URL.Query().Get("since_msg"); mid != "" {
			if seq, err := c.db.EventSeqForMessage(r.Context(), agentID, mid); err == nil {
				since = seq
			}
		}
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)

	// Subscribe BEFORE replaying so no live frame is missed between replay and
	// the live tail; durable duplicates are dropped by seq below.
	live, cancel := c.hub.subscribe(agentID)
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
	// Handshake frame (same as the global stream's connected): tells the client
	// the stream is open and which frontend build is being served.
	if err := writeFrame(streamFrame{Event: "connected", Params: map[string]any{"build": c.webuiBuild(), "agent_id": agentID}, At: time.Now().UnixMilli()}); err != nil {
		return
	}

	// Replay durable frames from the event log (source of truth).
	lastSeq := since
	replayed := map[int64]bool{}
	for {
		evs, err := c.db.Events(r.Context(), agentID, lastSeq, 500)
		if err != nil || len(evs) == 0 {
			break
		}
		for _, ev := range evs {
			lastSeq = ev.Seq
			replayed[ev.Seq] = true
			if f, ok := eventToFrame(ev); ok {
				if err := writeFrame(f); err != nil {
					return
				}
			}
		}
		if len(evs) < 500 {
			break
		}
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
			// Durable frames already replayed are skipped (a live publish may
			// race with the replay read). Ephemeral frames have Seq == 0.
			if f.Seq > 0 && (f.Seq <= lastSeq || replayed[f.Seq]) {
				continue
			}
			if f.Seq > 0 {
				replayed[f.Seq] = true
				if f.Seq > lastSeq {
					lastSeq = f.Seq
				}
			}
			if err := writeFrame(f); err != nil {
				return
			}
		}
	}
}

// startEventListener wires the store's durable-event listener to the live hub
// so committed events reach connected SSE clients immediately. Replay from the
// log still works without this (a client reconnecting with since gets them).
func (c *Core) startEventListener() {
	if c.hub == nil {
		return
	}
	c.db.SetEventListener(func(agentID string, ev store.Event) {
		if f, ok := eventToFrame(ev); ok {
			c.hub.publish(agentID, f)
		}
	})
}

var _ = context.Background
