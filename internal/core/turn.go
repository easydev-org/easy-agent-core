package core

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/easydev-org/easy-agent-core/internal/llm"
	"github.com/easydev-org/easy-agent-core/internal/mq"
	"github.com/easydev-org/easy-agent-core/internal/store"
)

// Turn end reasons. Only endReport moves the agent to idle.
const (
	endReport   = "report"
	endResource = "resource"
	endAsk      = "ask"
	endMax      = "max-steps"
	endWatcher  = "watcher"
	endError    = "error"
)

type toolOutcome struct {
	invoked   bool   // invoke submitted: stop the turn now
	terminate bool   // report / ask: stop the turn now
	reason    string // end reason when terminate/invoked
}

// toolDefs: five native tools: todo, report, resource, invoke, ask.
func toolDefs() []llm.ToolDef {
	todo := llm.ToolDef{
		Name: "todo",
		Description: "Read or replace this agent's todo list (persisted, visible to UI/watcher). " +
			"action=get returns the current list; action=set REPLACES the whole list with `todos` " +
			"(same semantics as opencode todowrite). Every call returns the full todo list.",
		Parameters: map[string]any{"type": "object", "additionalProperties": false, "properties": map[string]any{
			"action": map[string]any{"type": "string", "enum": []any{"get", "set"}},
			"todos": map[string]any{"type": "array", "items": map[string]any{
				"type": "object", "additionalProperties": false, "properties": map[string]any{
					"content":  map[string]any{"type": "string"},
					"status":   map[string]any{"type": "string", "enum": []any{"pending", "in_progress", "completed", "cancelled"}},
					"priority": map[string]any{"type": "string", "enum": []any{"high", "medium", "low"}},
				}, "required": []any{"content"},
			}},
		}, "required": []any{"action"}},
	}
	finalReport := llm.ToolDef{
		Name: "final-report",
		Description: "Deliver the FINAL report to the user and finish the turn (puts the agent idle). " +
			"This is the only way to stop working; plain text without a tool call is rejected by the checker. " +
			"Use stage-report for progress updates that do not end the turn.",
		Parameters: map[string]any{"type": "object", "additionalProperties": false, "properties": map[string]any{
			"content": map[string]any{"type": "string", "description": "The final report text."},
			"status":  map[string]any{"type": "string", "enum": []any{"done", "blocked", "partial"}},
		}, "required": []any{"content"}},
	}
	stageReport := llm.ToolDef{
		Name: "stage-report",
		Description: "Deliver a STAGE/progress report to the user WITHOUT ending the turn (the agent keeps working). " +
			"Use it periodically to say what has been done so far; use final-report to finish.",
		Parameters: map[string]any{"type": "object", "additionalProperties": false, "properties": map[string]any{
			"content": map[string]any{"type": "string", "description": "The stage report text."},
			"status":  map[string]any{"type": "string", "enum": []any{"done", "blocked", "partial", "in_progress"}},
		}, "required": []any{"content"}},
	}
	goalCheck := llm.ToolDef{
		Name: "goal-check",
		Description: "Judge whether the watcher's GOAL has been achieved. Call ONLY when the watcher asks you to " +
			"check the goal before stopping. Think first, then judge: achieved=true ends the goal; achieved=false " +
			"must list what is still missing (missing) so you can keep working.",
		Parameters: map[string]any{"type": "object", "additionalProperties": false, "properties": map[string]any{
			"achieved": map[string]any{"type": "boolean", "description": "true when the goal is fully achieved."},
			"reason":   map[string]any{"type": "string", "description": "Why the goal is or is not achieved."},
			"missing":  map[string]any{"type": "string", "description": "When achieved=false: what is still missing / not done."},
		}, "required": []any{"achieved", "reason"}},
	}
	res := llm.ToolDef{
		Name: "resource",
		Description: "Discover and manage resources (tools provided by resource services). " +
			"action=list|get: list resources/methods you can use (synchronous); " +
			"action=status: your accounts and their resources; action=request|release: ask admin for a resource / give one back. " +
			"To actually call a resource method use the separate `invoke` tool.",
		Parameters: map[string]any{"type": "object", "additionalProperties": false, "properties": map[string]any{
			"action":        map[string]any{"type": "string", "enum": []any{"list", "get", "status", "request", "release"}},
			"resource_type": map[string]any{"type": "string"},
			"resource_id":   map[string]any{"type": "string"},
			"reason":        map[string]any{"type": "string"},
		}, "required": []any{"action"}},
	}
	invoke := llm.ToolDef{
		Name: "invoke",
		Description: "Call a resource method (ASYNCHRONOUS). Submitting this ends the turn immediately; " +
			"the result arrives later as a new message. Use resource(action=get) first to see the method's args schema.",
		Parameters: map[string]any{"type": "object", "additionalProperties": false, "properties": map[string]any{
			"resource_type": map[string]any{"type": "string", "description": "e.g. workspace, github.repo"},
			"resource_id":   map[string]any{"type": "string", "description": "the resource instance id"},
			"method":        map[string]any{"type": "string", "description": "method_id from the resource manifest"},
			"args":          map[string]any{"type": "object", "description": "arguments for the method"},
		}, "required": []any{"resource_type", "resource_id", "method"}},
	}
	imageRead := llm.ToolDef{
		Name: "image_read",
		Description: "Read an image from the shared file service by file code. " +
			"Only accepts a file code (not a path or URL); if the file is an image (png/jpeg/gif/webp/bmp), " +
			"the image is attached to the conversation as a message; non-image files return an error.",
		Parameters: map[string]any{"type": "object", "additionalProperties": false, "properties": map[string]any{
			"file_code": map[string]any{"type": "string", "description": "file code from the file service (file:<code> or bare code)"},
		}, "required": []any{"file_code"}},
	}
	ask := llm.ToolDef{
		Name: "ask",
		Description: "Ask the user a question and end the turn (terminal tool: the agent goes idle until the answer arrives as a new message). " +
			"Every question MUST list options for the user to choose from; the UI always offers a free-form 'type your own answer' choice as well.",
		Parameters: map[string]any{"type": "object", "additionalProperties": false, "properties": map[string]any{
			"questions": map[string]any{"type": "array", "minItems": 1, "items": map[string]any{
				"type": "object", "additionalProperties": false,
				"properties": map[string]any{
					"question": map[string]any{"type": "string", "description": "The question text."},
					"header":   map[string]any{"type": "string", "description": "Short title (optional)."},
					"options": map[string]any{"type": "array", "minItems": 1, "items": map[string]any{
						"type": "object", "additionalProperties": false,
						"properties": map[string]any{
							"label":       map[string]any{"type": "string"},
							"description": map[string]any{"type": "string"},
						},
						"required": []any{"label"},
					}, "description": "Choices; at least one. A free-form 'type your own answer' option is added automatically."},
					"multiple": map[string]any{"type": "boolean", "description": "Allow selecting multiple options (default false)."},
					"custom":   map[string]any{"type": "boolean", "description": "Allow a free-form answer (default true)."},
				},
				"required": []any{"question", "options"},
			}},
		}, "required": []any{"questions"}},
	}
	return []llm.ToolDef{todo, finalReport, stageReport, goalCheck, res, invoke, imageRead, ask}
}

// checkResult is what the agent-side checker reported for one step.
type checkResult struct {
	ok      bool
	message string
}

// checkStep enforces the agent-side checkers:
//  1. No plain-text completion: every step MUST include at least one tool call.
//     Reasoning/text is still allowed alongside a tool call (thinking is not restricted).
//  2. A report must be produced within reportWithin steps of the triggering
//     user question; the last allowed step is restricted to report only.
func checkStep(step, reportWithin int, calls []llm.ToolCall, text string) checkResult {
	return checkStepLang(step, reportWithin, calls, text, "en")
}

func checkStepLang(step, reportWithin int, calls []llm.ToolCall, text, lang string) checkResult {
	if len(calls) == 0 {
		return checkResult{ok: false, message: coreMsg(lang, "checker.plain_text")}
	}
	for _, c := range calls {
		if c.Name == "final-report" || c.Name == "report" {
			return checkResult{ok: true}
		}
	}
	if reportWithin > 0 && step+1 >= reportWithin {
		return checkResult{ok: false, message: fmt.Sprintf(coreMsg(lang, "checker.report_now"), step+1, reportWithin)}
	}
	return checkResult{ok: true}
}

// turn runs model steps until report / ask / invoke / budget.
// It returns the end reason (see end* constants).
func (c *Core) turn(ctx context.Context, agent store.Agent, items []mq.Message, runID string) (string, error) {
	msgs, err := c.db.Messages(ctx, agent.ID, 0)
	if err != nil {
		return endError, err
	}
	history := rebuildChain(msgs)
	// Fold the drained inbox batch into the message chain idempotently: the
	// message id is derived from the inbox message's stable id (DedupKey or
	// JetStream stream sequence), so a redelivered message after a crash does
	// not append a duplicate user message.
	for _, it := range items {
		mid := "im_" + it.ID()
		if it.ID() == "" {
			mid = ""
		}
		role := "user"
		if it.Source == "system" && it.Kind == "system" {
			role = "system"
		}
		var m store.Message
		var created bool
		var err error
		if role == "system" {
			m, created, err = c.db.AppendSynthetic(ctx, store.Message{ID: mid, AgentID: agent.ID, Role: "system", Content: it.Body})
		} else {
			m, created, err = c.db.AppendMessageOnce(ctx, store.Message{ID: mid, AgentID: agent.ID, Role: role, Content: it.Body})
		}
		if err == nil && created {
			history = append(history, llm.Message{Role: llm.RoleUser, Content: formatInboxMessage(it, m.ID)})
		}
	}

	reportWithin := c.cfg.MaxSteps
	if reportWithin <= 0 {
		reportWithin = 12
	}
	for step := 0; step < reportWithin; step++ {
		if err := ctx.Err(); err != nil {
			return endError, err
		}
		if c.llm == nil {
			body, _ := json.Marshal(map[string]any{"content": fmt.Sprintf("(llm not configured) received %d message(s)", len(items)), "source": "offline-fallback"})
			_, _ = c.db.AddReport(ctx, agent.ID, body)
			return endReport, nil
		}
		tools := toolDefs()
		// Last allowed step: restrict the model to report only.
		if step+1 >= reportWithin {
			tools = onlyFinalReport(tools)
		}
		req := llm.ChatRequest{
			Model:    agent.Model,
			System:   systemPrompt(agent, reportWithin),
			Messages: history,
			Tools:    tools,
			// Force the model to call a tool: v4 toolChoice {"type":"required"}.
			// Verified against the real gateway (deepseek-v4.1-flash): with
			// "required" the response contains only a tool-call (no text-delta);
			// with "auto" it answers in plain text.
			ToolChoice: "required",
		}
		if step+1 >= reportWithin {
			req.ToolChoice = "final-report"
		}
		// The step id IS the persisted assistant message id (one id per step, as
		// in the legacy easyagent persistSink), so the live bubble and the
		// durable message row agree.
		stepID := fmt.Sprintf("step_%d_%d", time.Now().UnixNano(), step)
		prevID, _ := c.db.AgentTip(ctx, agent.ID)
		_ = prevID
		_, _ = c.db.AppendEventAndProject(ctx, agent.ID, store.EvStepStarted, map[string]any{
			"step_id": stepID, "message_id": stepID, "run_id": runID, "step_index": step,
		})
		// Context-budget compaction (legacy semantics):
		//  1. PROACTIVE: before each model step, if the estimated context
		//     (messages + system prompt + tool schemas) is at/above the
		//     effective threshold (min(window*0.9, force 900k)), fold first.
		//  2. PASSIVE: if the provider reports a context-overflow error, compact
		//     and retry the SAME step once.
		overflowRetried := false
		var text strings.Builder
		var calls []llm.ToolCall
		var stepErr error
		finishReason := ""
		var stepUsage *llm.Usage
		for {
			if budget, reason := compactThreshold(agent.ContextLimit, 0, DefaultForceCompactTokens); budget > 0 {
				est := EstimateMessages(history) + EstimateTokens(req.System) + EstimateToolSchema(tools)
				if est >= budget {
					if ok, cerr := c.CompactSession(ctx, agent.ID, reason); cerr == nil && ok {
						if msgs, merr := c.db.Messages(ctx, agent.ID, 0); merr == nil {
							history = rebuildChain(msgs)
							req.Messages = history
							slog.Info("compacted", "agent", agent.ID, "reason", reason, "estimated_tokens", est)
						}
					}
				}
			}
			stream, err := c.llm.RetryingStream(ctx, req, llm.RetryPolicy{MaxRetries: 2}, func(attempt int, delay time.Duration, err error) {
				slog.Warn("llm retry", "agent", agent.ID, "attempt", attempt, "delay", delay, "err", err)
				c.emitEphemeral(agent.ID, "retry", map[string]any{
					"message_id": stepID, "attempt": attempt, "delay_ms": delay.Milliseconds(),
					"reason": err.Error(), "run_id": runID,
				})
			})
			if err != nil {
				return endError, err
			}
			text.Reset()
			calls = nil
			stepErr = nil
			finishReason = ""
			stepUsage = nil
			for ev := range stream {
				switch ev.Type {
				case llm.EventTextDelta:
					text.WriteString(ev.Text)
					// Ephemeral live-only delta: never written to the event log;
					// the finished step message is the durable boundary.
					c.emitEphemeral(agent.ID, "text-delta", map[string]any{
						"id": stepID, "text": ev.Text, "message_id": stepID, "run_id": runID,
					})
				case llm.EventReasoningDelta:
					text.WriteString(ev.Text)
					c.emitEphemeral(agent.ID, "reasoning-delta", map[string]any{
						"id": stepID, "text": ev.Text, "message_id": stepID, "run_id": runID,
					})
				case llm.EventToolCall:
					if ev.ToolCall != nil {
						calls = append(calls, *ev.ToolCall)
					}
				case llm.EventToolInputStart:
					if ev.ToolCall != nil {
						c.emitEphemeral(agent.ID, "tool-input-start", map[string]any{
							"id": ev.ToolCall.ID, "toolCallId": ev.ToolCall.ID,
							"toolName": ev.ToolCall.Name, "message_id": stepID, "run_id": runID,
						})
					}
				case llm.EventToolInputDelta:
					id := ""
					if ev.ToolCall != nil {
						id = ev.ToolCall.ID
					}
					c.emitEphemeral(agent.ID, "tool-input-delta", map[string]any{
						"id": id, "toolCallId": id, "delta": ev.Text, "message_id": stepID, "run_id": runID,
					})
				case llm.EventToolInputEnd:
					id := ""
					if ev.ToolCall != nil {
						id = ev.ToolCall.ID
					}
					c.emitEphemeral(agent.ID, "tool-input-end", map[string]any{
						"id": id, "toolCallId": id, "message_id": stepID, "run_id": runID,
					})
				case llm.EventFinishStep:
					finishReason = ev.FinishReason
					stepUsage = ev.Usage
				case llm.EventError:
					stepErr = ev.Err
					if ev.Err != nil {
						c.emitEphemeral(agent.ID, "error", map[string]any{
							"error": ev.Err.Error(), "message": ev.Err.Error(), "message_id": stepID, "run_id": runID,
						})
					}
				}
			}
			if stepErr != nil && !overflowRetried && llm.IsContextOverflowError(stepErr) {
				overflowRetried = true
				if ok, cerr := c.CompactSession(ctx, agent.ID, "overflow"); cerr == nil && ok {
					if msgs, merr := c.db.Messages(ctx, agent.ID, 0); merr == nil {
						history = rebuildChain(msgs)
						req.Messages = history
						slog.Info("compacted", "agent", agent.ID, "reason", "overflow")
						continue // retry this step once with the folded history
					}
				}
			}
			break
		}
		stepReason := finishReason
		if stepErr != nil {
			stepReason = "error"
		}
		var inTok, outTok int64
		if stepUsage != nil {
			inTok, outTok = stepUsage.InputTokens, stepUsage.OutputTokens
		}
		_, _ = c.db.AppendEventAndProject(ctx, agent.ID, store.EvStepEnded, map[string]any{
			"step_id": stepID, "message_id": stepID, "finish_reason": stepReason,
			"input": inTok, "output": outTok,
		})
		if stepErr != nil {
			return endError, stepErr
		}
		if stepUsage != nil {
			_ = c.db.AddUsage(ctx, agent.ID, stepUsage.InputTokens, stepUsage.OutputTokens)
		}
		// WORKING periodic reminders (stale todo / no progress report) are
		// injected as user messages into this step's history.
		history = c.checkPeriodicReminders(ctx, agent.ID, history)
		req.Messages = history
		if tok, _ := c.db.InFlightInvocations(ctx, agent.ID); tok > 0 {
			// waiting on async invokes: still working
		}
		// finishReason "stop" means the model ended the step with plain text
		// instead of calling a tool. Persist the step and send a localized
		// system message to the agent's inbox telling it that stopping requires
		// the report tool; end this turn so the message starts the next one.
		if strings.EqualFold(finishReason, "stop") && len(calls) == 0 {
			assistantBody, _ := json.Marshal(map[string]any{"text": text.String()})
			_, _ = c.db.AppendMessage(ctx, store.Message{ID: stepID, AgentID: agent.ID, Role: "assistant", Content: assistantBody})
			body, _ := json.Marshal(map[string]any{"text": coreMsg(agent.Language, "stop.requires_report"), "i18n_key": "stop.requires_report", "lang": normalizeLang(agent.Language), "system": true})
			_ = c.q.Publish(ctx, mq.Message{AgentID: agent.ID, Source: "system", Kind: "system", Body: body})
			return endMax, nil
		}
		// Checkers (agent-side):
		chk := checkStepLang(step, reportWithin, calls, text.String(), agent.Language)
		if !chk.ok {
			assistantBody, _ := json.Marshal(map[string]any{"text": text.String()})
			_, _ = c.db.AppendMessage(ctx, store.Message{ID: stepID, AgentID: agent.ID, Role: "assistant", Content: assistantBody})
			history = append(history, llm.Message{Role: llm.RoleAssistant, Content: text.String()})
			history = append(history, llm.Message{Role: llm.RoleUser, Content: chk.message})
			if step+1 >= reportWithin {
				// Out of budget: synthesize a report so the turn cannot end without one.
				return c.forceReport(ctx, agent.ID, coreMsg(agent.Language, "forced_report.reason"))
			}
			continue
		}
		// Record assistant step with tool calls (text is reasoning/commentary).
		history = append(history, llm.Message{Role: llm.RoleAssistant, Content: text.String(), ToolCalls: calls})
		endReason := ""
		var toolResults []llm.Message
		// ONE assistant message per step carrying ALL tool calls (with the step id
		// as the message id). Previously the loop appended a copy per call.
		tcs := make([]map[string]any, 0, len(calls))
		for _, tc := range calls {
			tcs = append(tcs, map[string]any{"id": tc.ID, "name": tc.Name, "args": tc.Args})
		}
		ab, _ := json.Marshal(map[string]any{"text": text.String(), "tool_calls": tcs})
		_, _ = c.db.AppendMessage(ctx, store.Message{ID: stepID, AgentID: agent.ID, Role: "assistant", Content: ab})
		for _, tc := range calls {
			// Durable tool.called event before execution; a crash between called
			// and result leaves the call visible as unfinished in the event log.
			_, _ = c.db.AppendEventAndProject(ctx, agent.ID, store.EvToolCalled, map[string]any{
				"call_id": tc.ID, "step_id": stepID, "message_id": stepID, "name": tc.Name, "args": tc.Args,
			})
			result, out, img := c.runTool(ctx, agent.ID, tc)
			// tool.result only says success/failure: failure carries the reason,
			// success for invoke is just the ack (the real result arrives later
			// as a resource server event message).
			status := toolResultStatus(result)
			_, _ = c.db.AppendEventAndProject(ctx, agent.ID, store.EvToolResult, map[string]any{
				"call_id": tc.ID, "step_id": stepID, "message_id": stepID, "name": tc.Name,
				"content": result, "status": status,
			})
			tb, _ := json.Marshal(map[string]any{"tool_call_id": tc.ID, "name": tc.Name, "content": result})
			_, _ = c.db.AppendMessage(ctx, store.Message{ID: "tool_" + stepID + "_" + tc.ID, AgentID: agent.ID, Role: "tool", Content: tb})
			tm := llm.Message{Role: llm.RoleTool, ToolCallID: tc.ID, Name: tc.Name, Content: result}
			if img != nil {
				tm.Images = []llm.ImagePart{*img}
			}
			toolResults = append(toolResults, tm)
			if out.terminate || out.invoked {
				endReason = out.reason
				break
			}
		}
		if endReason != "" {
			return endReason, nil
		}
		history = append(history, toolResults...)
	}
	return c.forceReport(ctx, agent.ID, coreMsg(agent.Language, "forced_report.reason"))
}

// toolResultStatus classifies one synchronous tool outcome as ok/error.
// Failure carries a reason (text or JSON {ok:false,error}); success is either a
// native tool's ack/result or the invoke tool's ack (accepted=true).
func toolResultStatus(result string) string {
	trimmed := strings.TrimSpace(result)
	if strings.HasPrefix(trimmed, "{") {
		var m map[string]any
		if json.Unmarshal([]byte(trimmed), &m) == nil {
			if okv, has := m["ok"].(bool); has && !okv {
				return "error"
			}
			if e, has := m["error"]; has && e != nil {
				return "error"
			}
			if acc, has := m["accepted"].(bool); has && !acc {
				return "error"
			}
		}
	}
	for _, p := range []string{"unknown tool ", " rejected:", " failed:", "ask failed"} {
		if strings.HasPrefix(result, p) || strings.Contains(result, p) {
			return "error"
		}
	}
	return "ok"
}

func onlyFinalReport(tools []llm.ToolDef) []llm.ToolDef {
	for _, t := range tools {
		if t.Name == "final-report" {
			return []llm.ToolDef{t}
		}
	}
	return tools
}

func (c *Core) forceReport(ctx context.Context, agentID, reason string) (string, error) {
	body, _ := json.Marshal(map[string]any{"content": "[" + reason + "]", "status": "blocked", "forced": true})
	if _, err := c.db.AddReport(ctx, agentID, body); err != nil {
		return endError, err
	}
	_, _ = c.db.AppendMessage(ctx, store.Message{AgentID: agentID, Role: "assistant", Content: body})
	return endReport, nil
}

func formatInboxMessage(it mq.Message, id string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "[message id=%s source=%s kind=%s]\n", id, it.Source, it.Kind)
	b.Write(it.Body)
	return b.String()
}

func systemPrompt(agent store.Agent, reportWithin int) string {
	p := fmt.Sprintf("You are an agent on the easy-agent platform. Your native tools: todo, final-report, stage-report, goal-check, resource, invoke, image_read, ask.\n"+
		"Use todo(action=get|set, todos=[{content,status,priority}]) to manage your todo list (action=set replaces the whole list).\n"+
		"Use resource(list|get) to discover resources and their methods. Use the invoke tool to call a method: its tool result is the resource service's SYNCHRONOUS verdict — either an ack (accepted; the call is running) or an error (invalid arguments/forbidden/unknown method, with params_schema in `hint`: fix the call and retry in the same turn). After an accepted invoke your turn ends immediately; the real result arrives later as a new message.\n"+
		"Use image_read(file_code) to attach an image from the file service to the conversation.\n"+
		"Use ask(question) to ask the user something when you need information; the answer arrives as a new message.\n"+
		"Use stage-report(content, status) to report progress WITHOUT ending the turn; use final-report(content, status) to deliver the final answer and finish. final-report is the ONLY way to finish: plain text without a tool call is rejected, and you must call final-report within %d steps of the current question. Only final-report puts you into idle.\n"+
		"If a goal watcher is attached you may be asked to call goal-check(achieved, reason, missing) before stopping; do not stop without it.\n", reportWithin)
	if normalizeLang(agent.Language) == "zh" {
		p += "\n无论用户使用什么语言，你都必须始终用中文回复，并用中文进行思考。\n"
	} else {
		p += "\nRegardless of the language the user writes in, you must always reply and reason in English.\n"
	}
	if agent.SystemPrompt != "" {
		p += "\n" + agent.SystemPrompt
	}
	return p
}

func chainToLLM(msgs []store.Message) []llm.Message {
	out := make([]llm.Message, 0, len(msgs))
	for _, m := range msgs {
		var c map[string]any
		_ = json.Unmarshal(m.Content, &c)
		switch m.Role {
		case "system":
			// System/synthetic messages (e.g. the post-restart continue notice)
			// are surfaced to the model as user-role context lines so they are
			// part of the next step's history.
			text, _ := c["text"].(string)
			if text == "" {
				text, _ = c["content"].(string)
			}
			if text == "" {
				text = string(m.Content)
			}
			out = append(out, llm.Message{Role: llm.RoleUser, Content: "[system] " + text})
		case "user":
			text, _ := c["text"].(string)
			if text == "" {
				text = string(m.Content)
			}
			lm := llm.Message{Role: llm.RoleUser, Content: text}
			if code, _ := c["image_file"].(string); code != "" {
				if img, err := readImageFromFile(code); err == nil && img != nil {
					lm.Images = []llm.ImagePart{*img}
				}
			}
			out = append(out, lm)
		case "tool":
			cid, _ := c["tool_call_id"].(string)
			name, _ := c["name"].(string)
			content, _ := c["content"].(string)
			if content == "" {
				content = string(m.Content)
			}
			out = append(out, llm.Message{Role: llm.RoleTool, ToolCallID: cid, Name: name, Content: content})
		case "assistant":
			text, _ := c["text"].(string)
			var tcs []llm.ToolCall
			if raw, ok := c["tool_calls"].([]any); ok {
				for _, rt := range raw {
					if rm, ok := rt.(map[string]any); ok {
						id, _ := rm["id"].(string)
						name, _ := rm["name"].(string)
						args, _ := rm["args"].(string)
						tcs = append(tcs, llm.ToolCall{ID: id, Name: name, Args: args})
					}
				}
			}
			if text == "" {
				// report/question bodies are shown as assistant text in context
				if c["content"] != nil {
					text, _ = c["content"].(string)
				}
				if q, _ := c["question"].(string); q != "" {
					text = "(asked user) " + q
				}
				if qs, ok := c["questions"].([]any); ok {
					var parts []string
					for _, raw := range qs {
						if qm, ok := raw.(map[string]any); ok {
							q, _ := qm["question"].(string)
							var labels []string
							if opts, ok := qm["options"].([]any); ok {
								for _, o := range opts {
									switch ov := o.(type) {
									case string:
										labels = append(labels, ov)
									case map[string]any:
										if l, _ := ov["label"].(string); l != "" {
											labels = append(labels, l)
										}
									}
								}
							}
							parts = append(parts, q+" options=["+strings.Join(labels, ", ")+"]")
						}
					}
					if len(parts) > 0 {
						text = "(asked user) " + strings.Join(parts, "; ")
					}
				}
			}
			if text != "" || len(tcs) > 0 {
				out = append(out, llm.Message{Role: llm.RoleAssistant, Content: text, ToolCalls: tcs})
			}
		}
	}
	return out
}

// runTool executes one native tool call.
func (c *Core) runTool(ctx context.Context, agentID string, tc llm.ToolCall) (string, toolOutcome, *llm.ImagePart) {
	args := map[string]any{}
	_ = json.Unmarshal([]byte(tc.Args), &args)
	switch tc.Name {
	case "final-report", "report":
		content, _ := args["content"].(string)
		if content == "" {
			content = tc.Args
		}
		status, _ := args["status"].(string)
		if status == "" {
			status = "done"
		}
		body, _ := json.Marshal(map[string]any{"content": content, "status": status, "kind": "final-report"})
		if _, err := c.db.AddReport(ctx, agentID, body); err != nil {
			return "final-report failed: " + err.Error(), toolOutcome{terminate: true, reason: endError}, nil
		}
		_, _ = c.db.AppendMessage(ctx, store.Message{AgentID: agentID, Role: "assistant", Content: body})
		_ = c.db.SetLastReportAt(ctx, agentID)
		return "final report submitted", toolOutcome{terminate: true, reason: endReport}, nil
	case "stage-report":
		content, _ := args["content"].(string)
		if content == "" {
			content = tc.Args
		}
		status, _ := args["status"].(string)
		if status == "" {
			status = "in_progress"
		}
		body, _ := json.Marshal(map[string]any{"content": content, "status": status, "kind": "stage-report"})
		_, _ = c.db.AppendMessage(ctx, store.Message{AgentID: agentID, Role: "assistant", Content: body})
		_ = c.db.SetLastReportAt(ctx, agentID)
		return "stage report submitted (turn continues)", toolOutcome{}, nil
	case "goal-check":
		res, out := c.handleGoalCheck(ctx, agentID, args)
		return res, out, nil
	case "ask":
		qs, _ := args["questions"].([]any)
		if len(qs) == 0 {
			if question, _ := args["question"].(string); strings.TrimSpace(question) != "" {
				opts, _ := args["options"].([]any)
				qs = []any{map[string]any{"question": question, "options": opts}}
			}
		}
		if len(qs) == 0 {
			return "ask failed: questions[] is required, each with a question and at least one option", toolOutcome{}, nil
		}
		var violations []string
		norm := make([]map[string]any, 0, len(qs))
		for i, raw := range qs {
			qm, _ := raw.(map[string]any)
			qtext, _ := qm["question"].(string)
			if strings.TrimSpace(qtext) == "" {
				violations = append(violations, fmt.Sprintf("questions[%d].question is required", i))
			}
			opts, _ := qm["options"].([]any)
			if len(opts) == 0 {
				violations = append(violations, fmt.Sprintf("questions[%d].options must list at least one option", i))
			}
			seen := map[string]bool{}
			for j, o := range opts {
				var label string
				switch ov := o.(type) {
				case string:
					label = ov
				case map[string]any:
					label, _ = ov["label"].(string)
				}
				if strings.TrimSpace(label) == "" {
					violations = append(violations, fmt.Sprintf("questions[%d].options[%d].label is required", i, j))
				} else if seen[label] {
					violations = append(violations, fmt.Sprintf("questions[%d].options[%d].label %q is duplicated", i, j, label))
				}
				seen[label] = true
			}
			entry := map[string]any{"question": qtext, "options": opts, "custom": true}
			if h, _ := qm["header"].(string); h != "" {
				entry["header"] = h
			}
			if m, ok := qm["multiple"].(bool); ok {
				entry["multiple"] = m
			}
			if cu, ok := qm["custom"].(bool); ok {
				entry["custom"] = cu
			}
			norm = append(norm, entry)
		}
		if len(violations) > 0 {
			return "ask rejected: " + strings.Join(violations, "; "), toolOutcome{}, nil
		}
		body, _ := json.Marshal(map[string]any{"kind": "ask", "questions": norm})
		_, _ = c.db.AppendMessage(ctx, store.Message{AgentID: agentID, Role: "assistant", Content: body})
		return "question(s) sent to the user; the answer will arrive as a new message", toolOutcome{terminate: true, reason: endAsk}, nil
	case "todo":
		res, out := c.handleTodo(ctx, agentID, args)
		return res, out, nil
	case "image_read":
		res, img := c.runImageReadTool(ctx, agentID, args)
		return res, toolOutcome{}, img
	case "resource":
		res, invoked, terminate := c.runResourceTool(ctx, agentID, args)
		out := toolOutcome{invoked: invoked, terminate: terminate}
		if invoked {
			out.reason = endResource
		}
		return res, out, nil
	case "invoke":
		res, invoked, terminate := c.runInvokeTool(ctx, agentID, args)
		out := toolOutcome{invoked: invoked, terminate: terminate}
		if invoked {
			out.reason = endResource
		}
		return res, out, nil
	default:
		return "unknown tool " + tc.Name + "; available tools: todo, final-report, stage-report, goal-check, resource, invoke, image_read, ask", toolOutcome{}, nil
	}
}

// TodoItem is one entry of the persisted todo list (same shape as opencode).
type TodoItem struct {
	Content  string `json:"content"`
	Status   string `json:"status"`
	Priority string `json:"priority"`
}

type todoDoc struct {
	Todos []TodoItem `json:"todos"`
}

func (c *Core) loadTodo(ctx context.Context, agentID string) todoDoc {
	raw, _ := c.db.GetPlan(ctx, agentID)
	var doc todoDoc
	if len(raw) > 0 {
		var wrap struct {
			Todos []TodoItem `json:"todos"`
			Items []TodoItem `json:"items"` // tolerate earlier structured-plan prototype
			Plan  string     `json:"plan"`  // legacy string plan
		}
		if json.Unmarshal(raw, &wrap) == nil {
			doc.Todos = wrap.Todos
			if len(doc.Todos) == 0 {
				doc.Todos = wrap.Items
			}
			if len(doc.Todos) == 0 && wrap.Plan != "" {
				doc.Todos = []TodoItem{{Content: wrap.Plan, Status: "pending", Priority: "medium"}}
			}
		}
	}
	if doc.Todos == nil {
		doc.Todos = []TodoItem{}
	}
	return doc
}

// handleTodo implements only get and set(replace whole list), matching
// opencode's todowrite semantics. Every call returns the full list.
func (c *Core) handleTodo(ctx context.Context, agentID string, args map[string]any) (string, toolOutcome) {
	doc := c.loadTodo(ctx, agentID)
	action, _ := args["action"].(string)
	switch action {
	case "get", "":
		return todoResult(doc), toolOutcome{}
	case "set":
		rawItems, _ := args["todos"].([]any)
		items := make([]TodoItem, 0, len(rawItems))
		for i, r := range rawItems {
			m, _ := r.(map[string]any)
			it := TodoItem{Content: strArg(m, "content"), Status: strArg(m, "status"), Priority: strArg(m, "priority")}
			if it.Content == "" {
				return "todo rejected: todos[" + fmt.Sprint(i) + "].content is required", toolOutcome{}
			}
			if it.Status == "" {
				it.Status = "pending"
			}
			if it.Priority == "" {
				it.Priority = "medium"
			}
			if !validStatus(it.Status) {
				return "todo rejected: todos[" + fmt.Sprint(i) + "].status must be pending|in_progress|completed|cancelled", toolOutcome{}
			}
			if !validPriority(it.Priority) {
				return "todo rejected: todos[" + fmt.Sprint(i) + "].priority must be high|medium|low", toolOutcome{}
			}
			items = append(items, it)
		}
		doc.Todos = items
		raw, _ := json.Marshal(doc)
		if err := c.db.SetPlan(ctx, agentID, raw); err != nil {
			return "todo save failed: " + err.Error(), toolOutcome{}
		}
		in, out, _ := c.db.Usage(ctx, agentID)
		_ = c.db.SetTodoUpdated(ctx, agentID, in+out)
		return todoResult(doc), toolOutcome{}
	default:
		return "todo rejected: unknown action " + action + " (use get|set)", toolOutcome{}
	}
}

func todoResult(doc todoDoc) string {
	b, _ := json.Marshal(map[string]any{"todos": doc.Todos, "count": len(doc.Todos)})
	return string(b)
}

func strArg(m map[string]any, k string) string {
	if m == nil {
		return ""
	}
	v, _ := m[k].(string)
	return v
}

func validStatus(s string) bool {
	return s == "pending" || s == "in_progress" || s == "completed" || s == "cancelled"
}

func validPriority(s string) bool {
	return s == "high" || s == "medium" || s == "low"
}
