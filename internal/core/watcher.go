package core

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/easydev-org/easy-agent-core/internal/llm"
	"github.com/easydev-org/easy-agent-core/internal/mq"
	"github.com/easydev-org/easy-agent-core/internal/store"
)

// Watcher / idle gating ported from the legacy design (docs/DESIGN.md §6):
//
// When an agent would go idle (its turn ended without an in-flight invoke):
//   1. TODO (higher priority): if the todo list still has unfinished items,
//      remind the agent to finish them (or clear the list with
//      todo(action=set, todos=[])). The goal watcher waits for the next idle.
//   2. GOAL: an active watcher asks the agent to run the `goal-check` tool
//      (think first, then judge achieved + missing). achieved=true releases the
//      watcher (goal complete); achieved=false sends a `watcher` message with
//      what is missing so the agent keeps working.
// While WORKING (not idle), two periodic reminders are injected: stale todo
// (time or token budget without a todo update) and no progress report.
//
// In-flight invokes (accepted but no real result yet) mean the agent is
// WAITING, not idle: neither watcher nor idle reminders fire.

// defaults for the periodic working reminders
const (
	defaultTodoStaleAfter  = 30 * time.Minute
	defaultTodoStaleTokens = 3_000_000
	defaultReportStale     = 30 * time.Minute
)

// todoStaleAfter/reportStale are vars so tests can shorten them.
var (
	todoStaleAfter  = defaultTodoStaleAfter
	todoStaleTokens = int64(defaultTodoStaleTokens)
	reportStale     = defaultReportStale
)

// publishSystem sends a localized core system message into the agent's inbox.
func (c *Core) publishSystem(ctx context.Context, agentID, key, lang string, args ...any) {
	text := coreMsg(lang, key)
	if len(args) > 0 {
		text = fmt.Sprintf(text, args...)
	}
	body, _ := json.Marshal(map[string]any{"text": text, "i18n_key": key, "lang": normalizeLang(lang), "system": true})
	_ = c.q.Publish(ctx, mq.Message{AgentID: agentID, Source: "system", Kind: "system", Body: body})
}

// publishWatcher sends a watcher-sourced trigger message.
func (c *Core) publishWatcher(ctx context.Context, agentID, key, lang string, args ...any) {
	text := coreMsg(lang, key)
	if len(args) > 0 {
		text = fmt.Sprintf(text, args...)
	}
	body, _ := json.Marshal(map[string]any{"text": text, "i18n_key": key, "lang": normalizeLang(lang), "watcher": true})
	_ = c.q.Publish(ctx, mq.Message{AgentID: agentID, Source: "watcher", Kind: "watcher", Body: body})
}

// handleGoalCheck implements the dedicated goal-judgement tool.
func (c *Core) handleGoalCheck(ctx context.Context, agentID string, args map[string]any) (string, toolOutcome) {
	achieved, _ := args["achieved"].(bool)
	reason, _ := args["reason"].(string)
	missing, _ := args["missing"].(string)
	if strings.TrimSpace(reason) == "" {
		return "goal-check rejected: reason is required (explain why the goal is or is not achieved)", toolOutcome{}
	}
	agent, err := c.db.GetAgent(ctx, agentID)
	if err != nil {
		return "goal-check failed: " + err.Error(), toolOutcome{}
	}
	lang := normalizeLang(agent.Language)
	ws, err := c.db.ActiveWatchers(ctx, agentID)
	if err != nil || len(ws) == 0 {
		if achieved {
			return "goal-check recorded: achieved (no active watcher to release)", toolOutcome{}
		}
		return "goal-check recorded: not achieved (no active watcher)", toolOutcome{}
	}
	w := ws[0]
	attempts := w.Attempts + 1
	verdict := "not_done"
	if achieved {
		verdict = "done"
	}
	if err := c.db.UpdateWatcherVerdict(ctx, w.ID, attempts, verdict, reason, missing); err != nil {
		return "goal-check failed: " + err.Error(), toolOutcome{}
	}
	if achieved {
		_ = c.db.SetWatcherStatus(ctx, w.ID, "achieved")
		c.publishSystem(ctx, agentID, "watcher.achieved", lang)
		return "goal-check: achieved=true; watcher released (goal complete). You may now finish with final-report.", toolOutcome{invoked: true, reason: endWatcher}
	}
	// not achieved: list what is still missing so the agent keeps working.
	if strings.TrimSpace(missing) == "" {
		missing = reason
	}
	if w.MaxRechecks > 0 && attempts >= w.MaxRechecks {
		_ = c.db.SetWatcherStatus(ctx, w.ID, "exhausted")
		c.publishWatcher(ctx, agentID, "watcher.exhausted", lang, w.Goal)
		return "goal-check: achieved=false but recheck limit reached; watcher released (exhausted). Still missing: " + missing, toolOutcome{invoked: true, reason: endWatcher}
	}
	c.publishWatcher(ctx, agentID, "watcher.not_achieved", lang, missing)
	return "goal-check: achieved=false; watcher says still missing: " + missing + ". The watcher message will start a new turn.", toolOutcome{invoked: true, reason: endWatcher}
}

// maybeIdleNudges runs when a turn ended and the agent would go idle. It
// returns true when a nudge message was published (the agent will be woken for
// another turn, so it must not be marked idle).
//
// Priority: todo reminder (unfinished todo) > goal watcher. If a reminder was
// sent, the agent keeps working and the watcher waits for the next idle.
func (c *Core) maybeIdleNudges(ctx context.Context, agent store.Agent) bool {
	// In-flight invokes => WAITING, not idle: no watcher, no idle reminders.
	if n, err := c.db.InFlightInvocations(ctx, agent.ID); err == nil && n > 0 {
		return false
	}
	lang := normalizeLang(agent.Language)
	// 1. TODO higher priority than goal: unfinished items still on the list.
	doc := c.loadTodo(ctx, agent.ID)
	unfinished := 0
	for _, t := range doc.Todos {
		if t.Status == "pending" || t.Status == "in_progress" {
			unfinished++
		}
	}
	if unfinished > 0 {
		c.publishSystem(ctx, agent.ID, "idle.todo.reminder", lang)
		_ = c.db.SetActivity(ctx, agent.ID, "working")
		return true
	}
	// 2. Active watcher(s): ask for the dedicated goal-check tool.
	ws, err := c.db.ActiveWatchers(ctx, agent.ID)
	if err == nil && len(ws) > 0 {
		w := ws[0]
		c.publishWatcher(ctx, agent.ID, "watcher.goal_check", lang, w.Goal)
		_ = c.db.SetActivity(ctx, agent.ID, "working")
		return true
	}
	return false
}

// checkPeriodicReminders runs while WORKING: stale todo (time or tokens since
// the last todo update) and missing progress report. Reminders are appended to
// the model history as user messages and also published to the inbox as
// system messages (visible in the UI). Returned history is fed to the LLM.
func (c *Core) checkPeriodicReminders(ctx context.Context, agentID string, history []llm.Message) []llm.Message {
	agent, err := c.db.GetAgent(ctx, agentID)
	if err != nil {
		return history
	}
	lang := normalizeLang(agent.Language)
	mk, err := c.db.GetAgentMarkers(ctx, agentID)
	if err != nil {
		return history
	}
	now := time.Now()
	in, out, _ := c.db.Usage(ctx, agentID)
	sinceMark := (in + out) - mk.TodoTokenMark

	// stale todo: time since last todo update OR tokens consumed since then.
	if mk.TodoUpdatedAt != "" {
		if t, perr := parseDBTime(mk.TodoUpdatedAt); perr == nil {
			staleTime := now.Sub(t) >= todoStaleAfter
			staleTokens := todoStaleTokens > 0 && sinceMark >= todoStaleTokens
			if (staleTime || staleTokens) && !c.remindedRecently(agentID, "todo.stale", 30*time.Minute) {
				text := coreMsg(lang, "todo.stale")
				history = append(history, llm.Message{Role: llm.RoleUser, Content: "[reminder] " + text})
				c.markReminded(agentID, "todo.stale")
				c.publishSystem(ctx, agentID, "todo.stale", lang)
				_ = c.db.SetTodoUpdated(ctx, agentID, in+out) // reset both clocks
			}
		}
	}
	// no progress report for a long time.
	if mk.LastReportAt != "" {
		if t, perr := parseDBTime(mk.LastReportAt); perr == nil && now.Sub(t) >= reportStale {
			if !c.remindedRecently(agentID, "report.reminder", 30*time.Minute) {
				text := coreMsg(lang, "report.reminder")
				history = append(history, llm.Message{Role: llm.RoleUser, Content: "[reminder] " + text})
				c.markReminded(agentID, "report.reminder")
				c.publishSystem(ctx, agentID, "report.reminder", lang)
				_ = c.db.SetLastReportAt(ctx, agentID)
			}
		}
	}
	return history
}

func parseDBTime(s string) (time.Time, error) {
	if s == "" {
		return time.Time{}, fmt.Errorf("empty")
	}
	for _, layout := range []string{"2006-01-02 15:04:05", time.RFC3339, "2006-01-02T15:04:05Z"} {
		if t, err := time.Parse(layout, s); err == nil {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("bad time %q", s)
}

// reminder state is in-memory (prototype): key = agentID + "|" + key.
var (
	reminderMu       sync.Mutex
	reminderCooldown = map[string]time.Time{}
)

func (c *Core) remindedRecently(agentID, key string, within time.Duration) bool {
	reminderMu.Lock()
	defer reminderMu.Unlock()
	t, ok := reminderCooldown[agentID+"|"+key]
	return ok && time.Since(t) < within
}

func (c *Core) markReminded(agentID, key string) {
	reminderMu.Lock()
	defer reminderMu.Unlock()
	reminderCooldown[agentID+"|"+key] = time.Now()
}
