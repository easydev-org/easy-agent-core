package core

import (
	"testing"

	"github.com/easydev-org/easy-agent-core/internal/llm"
)

func call(name string) llm.ToolCall { return llm.ToolCall{ID: "1", Name: name, Args: "{}"} }

func TestCheckStepPlainTextRejected(t *testing.T) {
	r := checkStep(0, 5, nil, "just thinking out loud")
	if r.ok || r.message == "" {
		t.Fatalf("plain text without tool call must be rejected: %+v", r)
	}
}

func TestCheckStepToolCallAllowed(t *testing.T) {
	if r := checkStep(0, 5, []llm.ToolCall{call("invoke")}, "thinking..."); !r.ok {
		t.Fatalf("tool call with thinking should be allowed: %+v", r)
	}
	if r := checkStep(0, 5, []llm.ToolCall{call("ask")}, ""); !r.ok {
		t.Fatalf("ask should be allowed: %+v", r)
	}
}

func TestCheckStepReportWithinBudget(t *testing.T) {
	// last allowed step must be report
	if r := checkStep(4, 5, []llm.ToolCall{call("todo")}, ""); r.ok {
		t.Fatalf("non-report call on final step must be rejected")
	}
	if r := checkStep(4, 5, []llm.ToolCall{call("report")}, ""); !r.ok {
		t.Fatalf("report on final step must be allowed")
	}
	if r := checkStep(2, 5, []llm.ToolCall{call("todo")}, ""); !r.ok {
		t.Fatalf("non-report before final step should be allowed")
	}
}

// Note: handlePlan is exercised end-to-end in the pod; here we test the pure
// helpers and the plan item validation.
func TestPlanHelpers(t *testing.T) {
	if !validStatus("in_progress") || validStatus("done") {
		t.Fatal("validStatus")
	}
	if !validPriority("high") || validPriority("urgent") {
		t.Fatal("validPriority")
	}
}
