package core

import "strings"

// i18n: all core-generated messages are localized according to the agent's
// working language (agents.language: "zh" | "en", default "en").

func normalizeLang(lang string) string {
	l := strings.ToLower(strings.TrimSpace(lang))
	if strings.HasPrefix(l, "zh") {
		return "zh"
	}
	return "en"
}

// coreMessages holds every system/checker message in the supported languages.
var coreMessages = map[string]map[string]string{
	"stop.requires_report": {
		"zh": "如果你想停止工作，必须调用 final-report 工具做最终汇报（进度汇报请用 stage-report，它不会终止本轮）。",
		"en": "If you want to stop working, you must call the final-report tool to deliver the final report (use stage-report for progress reports; it does not end the turn).",
	},
	"checker.plain_text": {
		"zh": "CHECKER：不允许只输出纯文本而不调用工具。你现在必须调用一个工具：用 final-report(content) 结束，用 stage-report(content) 汇报进度，用 ask(question) 提问，或用 resource(...) 行动。可以有思考，但每一步都必须有工具调用。",
		"en": "CHECKER: plain text without a tool call is not allowed. You must call a tool now: use final-report(content) to finish, stage-report(content) for progress, ask(question) to ask the user, or resource(...) to act. Thinking is fine, but a tool call is required in every step.",
	},
	"checker.report_now": {
		"zh": "CHECKER：你现在必须立即产出最终报告（第 %d 步，共允许 %d 步）。立即调用 final-report(content, status)；此阶段其他工具不可用。",
		"en": "CHECKER: you must produce the final report NOW (step %d of %d allowed). Call final-report(content, status) immediately; other tools are unavailable at this point.",
	},
	"forced_report.reason": {
		"zh": "checker：步数预算耗尽仍未调用 final-report",
		"en": "checker: step budget exhausted without calling final-report",
	},
	// ---- watcher (goal monitoring) ----
	"watcher.goal_check": {
		"zh": "目标监控：当前目标为「%s」。请先思考当前工作是否已经达成该目标，然后调用 goal-check 工具做出判断（achieved=true/false，reason 说明理由；未达成时在 missing 中列出哪些地方未达成）。只有 goal-check 判定达成后你才允许停止。",
		"en": "Goal watcher: the current goal is \"%s\". Think about whether the work has achieved this goal, then call the goal-check tool to judge it (achieved=true/false with a reason; when not achieved list what is missing in `missing`). You may only stop after goal-check judges the goal achieved.",
	},
	"watcher.exhausted": {
		"zh": "目标监控：watcher「%s」的检查次数已达上限，已解除。",
		"en": "Goal watcher: watcher \"%s\" reached its recheck limit and was released.",
	},
	"watcher.achieved": {
		"zh": "目标已达成，watcher 已解除（goal complete）。你可以调用 final-report 收尾。",
		"en": "Goal achieved; the watcher is released (goal complete). You may finish with final-report.",
	},
	"watcher.not_achieved": {
		"zh": "目标尚未达成，未达成的地方：%s。请继续工作并补齐这些部分。",
		"en": "Goal not achieved yet. Still missing: %s. Keep working and address these parts.",
	},
	// ---- idle / periodic reminders ----
	"idle.todo.reminder": {
		"zh": "空闲检查：你的 todo 列表还没有清空。请继续处理未完成的事项并更新 todo；如果全部完成，请调用 todo(action=set, todos=[]) 清空后再停止。",
		"en": "Idle check: your todo list is not empty. Continue working on the unfinished items and update todo; if everything is done, call todo(action=set, todos=[]) to clear it before stopping.",
	},
	"todo.stale": {
		"zh": "提醒：你已经较长时间（或消耗了大量上下文 token）没有更新 todo 了。请调用 todo(action=get|set) 检查并更新当前待办进度。",
		"en": "Reminder: you have not updated your todo list for a long time (or consumed a lot of context tokens). Call todo(action=get|set) to review and update your progress.",
	},
	"report.reminder": {
		"zh": "提醒：你已经较长时间没有汇报进度了。请调用 stage-report 汇报当前进展（不会终止本轮）；全部完成后用 final-report 收尾。",
		"en": "Reminder: you have not reported progress for a long time. Call stage-report to report your current progress (it does not end the turn); finish with final-report when done.",
	},
}

func coreMsg(lang, key string) string {
	l := normalizeLang(lang)
	if m, ok := coreMessages[key]; ok {
		if s, ok := m[l]; ok {
			return s
		}
		if s, ok := m["en"]; ok {
			return s
		}
	}
	return key
}
