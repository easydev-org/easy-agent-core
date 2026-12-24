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
		"zh": "如果你想停止工作，必须调用 report 工具做最终汇报。",
		"en": "If you want to stop working, you must call the report tool to deliver the final report.",
	},
	"checker.plain_text": {
		"zh": "CHECKER：不允许只输出纯文本而不调用工具。你现在必须调用一个工具：用 report(content) 结束，用 ask(question) 提问，或用 resource(...) 行动。可以有思考，但每一步都必须有工具调用。",
		"en": "CHECKER: plain text without a tool call is not allowed. You must call a tool now: use report(content) to finish, ask(question) to ask the user, or resource(...) to act. Thinking is fine, but a tool call is required in every step.",
	},
	"checker.report_now": {
		"zh": "CHECKER：你现在必须立即产出最终报告（第 %d 步，共允许 %d 步）。立即调用 report(content, status)；此阶段其他工具不可用。",
		"en": "CHECKER: you must produce the final report NOW (step %d of %d allowed). Call report(content, status) immediately; other tools are unavailable at this point.",
	},
	"forced_report.reason": {
		"zh": "checker：步数预算耗尽仍未调用 report",
		"en": "checker: step budget exhausted without calling report",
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
