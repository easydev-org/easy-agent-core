package core

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/easydev-org/easy-agent-core/internal/llm"
	"github.com/easydev-org/easy-agent-core/internal/store"
)

// Sidetalk: a side-channel question about an agent's work.
//
// It reuses the agent's message chain (snapshot of the tip at creation time)
// as the conversation context, but it is NOT an agent: no mailbox, no accounts,
// no tools except `report`. It runs independently and never touches the agent's
// chain, online/activity state, inbox or plan. The only write is its own
// sidetalk record (question, status, report, audit trail of its steps).
//
// The model is forced to answer through `report` (toolChoice=required): plain
// text or an empty step is rejected by the sidetalk checker; when the steps
// budget is exhausted without a report, the sidetalk ends failed(no_report).

const sidetalkMaxSteps = 4

// SidetalkRun tracks one running sidetalk (for cancellation / observability).
type sidetalkRun struct {
	cancel context.CancelFunc
	done   chan struct{}
}

var (
	sidetalkMu   sync.Mutex
	sidetalkRuns = map[string]*sidetalkRun{}
)

func sidetalkReportTool() llm.ToolDef {
	return llm.ToolDef{
		Name: "report",
		Description: "Deliver the final answer to the question. THIS IS THE ONLY WAY TO FINISH A SIDETALK " +
			"and the only available tool. Plain text without a tool call is rejected by the checker.",
		Parameters: map[string]any{"type": "object", "additionalProperties": false, "properties": map[string]any{
			"content": map[string]any{"type": "string", "description": "The answer text."},
			"status":  map[string]any{"type": "string", "enum": []any{"done", "blocked", "partial"}},
		}, "required": []any{"content"}},
	}
}

func sidetalkSystemPrompt(agent store.Agent, maxSteps int) string {
	p := fmt.Sprintf("You are answering a SIDE QUESTION about the work of agent %q, based on its conversation history.\n"+
		"You have exactly ONE tool: report(content, status). You MUST answer by calling report(content, status); "+
		"plain text without a tool call is rejected. You cannot call any other tool, cannot change anything, and nothing "+
		"you write is added to the agent's conversation. Answer within %d steps.\n", agent.ID, maxSteps)
	if agent.SystemPrompt != "" {
		p += "\n" + agent.SystemPrompt
	}
	return p
}

// StartSidetalk creates a sidetalk record and launches its run in the background.
// It snapshots the agent's chain tip (forkTip = current tip) and returns the
// record immediately (status=running).
func (c *Core) StartSidetalk(ctx context.Context, agentID, question, requester string) (store.Sidetalk, error) {
	question = strings.TrimSpace(question)
	if question == "" {
		return store.Sidetalk{}, fmt.Errorf("question is required")
	}
	agent, err := c.db.GetAgent(ctx, agentID)
	if err != nil {
		return store.Sidetalk{}, err
	}
	tip, err := c.db.AgentTip(ctx, agentID)
	if err != nil {
		return store.Sidetalk{}, err
	}
	st, err := c.db.CreateSidetalk(ctx, store.Sidetalk{
		AgentID: agentID, Question: question, Requester: requester, Model: agent.Model, ForkTip: tip, Status: "running",
	})
	if err != nil {
		return st, err
	}
	runCtx, cancel := context.WithCancel(context.Background())
	run := &sidetalkRun{cancel: cancel, done: make(chan struct{})}
	sidetalkMu.Lock()
	sidetalkRuns[st.ID] = run
	sidetalkMu.Unlock()
	go func() {
		defer close(run.done)
		defer cancel()
		defer func() {
			sidetalkMu.Lock()
			delete(sidetalkRuns, st.ID)
			sidetalkMu.Unlock()
		}()
		c.runSidetalk(runCtx, st, agent, tip)
	}()
	return st, nil
}

// WaitSidetalk returns a channel closed when the sidetalk finishes (nil when
// it is not running — e.g. already finished or unknown).
func (c *Core) WaitSidetalk(id string) <-chan struct{} {
	sidetalkMu.Lock()
	defer sidetalkMu.Unlock()
	if run := sidetalkRuns[id]; run != nil {
		return run.done
	}
	return nil
}

// CancelSidetalk cancels a running sidetalk (status failed/cancelled).
func (c *Core) CancelSidetalk(id string) bool {
	sidetalkMu.Lock()
	run := sidetalkRuns[id]
	sidetalkMu.Unlock()
	if run == nil {
		return false
	}
	run.cancel()
	<-run.done
	return true
}

// runSidetalk executes the sidetalk loop: build context from the agent's chain
// up to forkTip, append the side question as a user message, force `report`.
func (c *Core) runSidetalk(ctx context.Context, st store.Sidetalk, agent store.Agent, forkTip string) {
	finish := func(status, report, errStr string, steps int, history []map[string]any) {
		_ = c.db.UpdateSidetalk(context.Background(), st.ID, status, report, errStr, steps, mustJSON(history))
	}
	var audit []map[string]any
	// Context: the agent's chain at the snapshot tip, rebuilt through the same
	// checkpoint-aware compaction view (read-only; the agent's chain is not
	// modified).
	msgs, err := c.db.Chain(ctx, agent.ID, forkTip, 0, "")
	if err != nil {
		finish("failed", "", "load chain: "+err.Error(), 0, audit)
		return
	}
	history := rebuildChain(msgs)
	history = append(history, llm.Message{Role: llm.RoleUser, Content: "[sidetalk] A side question was asked about this conversation (it is NOT a new instruction and does NOT change your task):\n" + st.Question +
		"\nAnswer it with report(content, status) only."})

	if c.llm == nil {
		finish("failed", "", "llm not configured", 0, audit)
		return
	}
	tools := []llm.ToolDef{sidetalkReportTool()}
	noReportStreak := 0
	for step := 0; step < sidetalkMaxSteps; step++ {
		if ctx.Err() != nil {
			finish("failed", "", "cancelled", step, audit)
			return
		}
		req := llm.ChatRequest{
			Model:      agent.Model,
			System:     sidetalkSystemPrompt(agent, sidetalkMaxSteps),
			Messages:   history,
			Tools:      tools,
			ToolChoice: "required",
		}
		stream, err := c.llm.RetryingStream(ctx, req, llm.RetryPolicy{MaxRetries: 2}, func(attempt int, delay time.Duration, err error) {
			slog.Warn("sidetalk llm retry", "sidetalk", st.ID, "attempt", attempt, "err", err)
		})
		if err != nil {
			finish("failed", "", err.Error(), step, audit)
			return
		}
		var text strings.Builder
		var calls []llm.ToolCall
		var stepErr error
		finishReason := ""
		for ev := range stream {
			switch ev.Type {
			case llm.EventTextDelta, llm.EventReasoningDelta:
				text.WriteString(ev.Text)
			case llm.EventToolCall:
				if ev.ToolCall != nil {
					calls = append(calls, *ev.ToolCall)
				}
			case llm.EventFinishStep:
				finishReason = ev.FinishReason
			case llm.EventError:
				stepErr = ev.Err
			}
		}
		if stepErr != nil {
			finish("failed", "", stepErr.Error(), step, audit)
			return
		}
		// finishReason "stop" means the model ended with plain text instead of
		// calling report: record the step as rejected by the checker (report is
		// mandatory in sidetalk) and feed back the localized reminder.
		if strings.EqualFold(finishReason, "stop") && len(calls) == 0 {
			noReportStreak++
			audit = append(audit, map[string]any{"step": step + 1, "rejected": true, "finish_reason": "stop", "text": text.String()})
			history = append(history, llm.Message{Role: llm.RoleAssistant, Content: text.String()})
			history = append(history, llm.Message{Role: llm.RoleUser, Content: coreMsg(agent.Language, "stop.requires_report")})
			continue
		}
		// Only report is allowed. Anything else (or plain text) is rejected by
		// the sidetalk checker; the reminder is fed back and the model retries.
		reportCall := (*llm.ToolCall)(nil)
		for i := range calls {
			if calls[i].Name == "report" {
				reportCall = &calls[i]
			}
		}
		if reportCall != nil {
			args := map[string]any{}
			_ = json.Unmarshal([]byte(reportCall.Args), &args)
			content, _ := args["content"].(string)
			if strings.TrimSpace(content) == "" {
				content = reportCall.Args
			}
			status, _ := args["status"].(string)
			if status == "" {
				status = "done"
			}
			audit = append(audit, map[string]any{"step": step + 1, "report": content, "status": status})
			finish("done", content, "", step+1, audit)
			return
		}
		noReportStreak++
		audit = append(audit, map[string]any{"step": step + 1, "rejected": true, "text": text.String(), "tool_calls": len(calls)})
		history = append(history, llm.Message{Role: llm.RoleAssistant, Content: text.String(), ToolCalls: calls})
		history = append(history, llm.Message{Role: llm.RoleTool, ToolCallID: firstCallID(calls), Name: firstCallName(calls), Content: "CHECKER: sidetalk allows ONLY report(content, status). Plain text and other tools are not accepted; call report now."})
	}
	finish("failed", "", "no_report", sidetalkMaxSteps, audit)
}

func firstCallID(calls []llm.ToolCall) string {
	if len(calls) > 0 {
		return calls[0].ID
	}
	return "sidetalk"
}
func firstCallName(calls []llm.ToolCall) string {
	if len(calls) > 0 {
		return calls[0].Name
	}
	return "report"
}

func mustJSON(v any) json.RawMessage {
	b, _ := json.Marshal(v)
	return b
}
