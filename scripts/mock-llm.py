#!/usr/bin/env python3
"""Mock of the AI SDK v4 language-model endpoint for end-to-end tests.

Scenarios are selected by keywords in the last user message / history:
  - "ask-me":        first asks the user via ask(); after the answer (history
                     contains "answer from user") calls report().
  - "plain-first":   first replies with plain text and NO tool call (must be
                     rejected by the checker), then calls report().
  - "loop":          keeps calling todo() until tools are restricted to report
                     only, then calls report().
  - default:         calls resource(invoke exec) once, then report() after the
                     result message arrives.
"""
import json
from http.server import BaseHTTPRequestHandler, HTTPServer


class H(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def do_POST(self):
        n = int(self.headers.get("content-length", "0"))
        body = json.loads(self.rfile.read(n) or b"{}")
        prompt = body.get("prompt", [])
        tools = body.get("tools", [])
        tool_names = [t.get("name") for t in tools]
        msgs = []
        for p in prompt:
            role = p.get("role")
            content = p.get("content")
            if isinstance(content, str):
                text = content
            elif isinstance(content, list):
                parts = []
                for x in content:
                    if not isinstance(x, dict):
                        continue
                    if "text" in x:
                        parts.append(x.get("text", ""))
                    elif x.get("type") == "tool-call":
                        parts.append("[tool-call:%s %s]" % (x.get("toolName"), json.dumps(x.get("input"))))
                    elif x.get("type") == "tool-result":
                        outputs = x.get("output", {})
                        val = outputs.get("value") if isinstance(outputs, dict) else outputs
                        parts.append("[tool-result:%s]" % (val if isinstance(val, str) else json.dumps(val)))
                text = " ".join(parts)
            else:
                text = ""
            msgs.append((role, text))
        all_text = "\n".join(t for _, t in msgs)
        last_user = ""
        for role, text in reversed(msgs):
            if role == "user":
                last_user = text
                break

        def tool_call(name, args):
            return {"type": "tool-call", "toolCallId": "tc-" + name, "toolName": name, "input": json.dumps(args)}

        if "image-read:" in all_text and "ack: image attached" not in all_text and "CHECKER" not in last_user:
            import re as _re
            m = _re.search(r"image-read:([0-9a-f]{8,})", all_text)
            code = m.group(1) if m else ""
            frames = [tool_call("image_read", {"file_code": code}),
                      {"type": "finish", "finishReason": {"unified": "tool-calls", "raw": "tool-calls"}, "usage": {"inputTokens": {"total": 1}, "outputTokens": {"total": 1}}}]
        elif "ack: image attached" in all_text:
            frames = [tool_call("report", {"content": "I saw the image in the tool result.", "status": "done"}),
                      {"type": "finish", "finishReason": {"unified": "tool-calls", "raw": "tool-calls"}, "usage": {"inputTokens": {"total": 1}, "outputTokens": {"total": 1}}}]
        elif "request-me" in all_text and "request_id" in last_user and "approved and provisioned" not in all_text:
            frames = [tool_call("report", {"content": "Resource request submitted; waiting for admin approval.", "status": "blocked"}),
                      {"type": "finish", "finishReason": {"unified": "tool-calls", "raw": "tool-calls"}, "usage": {"inputTokens": {"total": 1}, "outputTokens": {"total": 1}}}]
        elif "request-me" in all_text and "approved and provisioned" not in all_text:
            frames = [tool_call("resource", {"action": "request", "resource_type": "workspace", "resource_id": "ws-req",
                                             "reason": "need a workspace to build the project", "scope": "workspace:write"}),
                      {"type": "finish", "finishReason": {"unified": "tool-calls", "raw": "tool-calls"}, "usage": {"inputTokens": {"total": 1}, "outputTokens": {"total": 1}}}]
        elif "request-me" in all_text and "approved and provisioned" in all_text and "call_id" not in all_text:
            frames = [tool_call("invoke", {"resource_type": "workspace", "resource_id": "ws-req",
                                           "method": "exec", "args": {"cmd": "echo requested-workspace > req.txt && cat req.txt"}}),
                      {"type": "finish", "finishReason": {"unified": "tool-calls", "raw": "tool-calls"}, "usage": {"inputTokens": {"total": 1}, "outputTokens": {"total": 1}}}]
        elif "plain-first" in all_text and "CHECKER" not in last_user:
            # model tries to answer in plain text only (no tool call) -> checker must reject
            frames = [{"type": "text-delta", "id": "t", "delta": "I think the answer is 42."},
                      {"type": "finish", "finishReason": {"unified": "stop", "raw": "stop"}, "usage": {"inputTokens": {"total": 1}, "outputTokens": {"total": 1}}}]
        elif "ask-me" in all_text and "answer from user" not in all_text:
            frames = [tool_call("ask", {"questions": [{"header": "Branch", "question": "Which branch should I use?",
                                                       "options": [{"label": "main", "description": "default branch"},
                                                                   {"label": "feature/x", "description": "feature branch"}]}]}),
                      {"type": "finish", "finishReason": {"unified": "tool-calls", "raw": "tool-calls"}, "usage": {"inputTokens": {"total": 1}, "outputTokens": {"total": 1}}}]
        elif "loop" in all_text and tool_names != ["report"]:
            frames = [tool_call("todo", {"action": "set", "todos": [{"content": "still working", "status": "in_progress", "priority": "high"}]}),
                      {"type": "finish", "finishReason": {"unified": "tool-calls", "raw": "tool-calls"}, "usage": {"inputTokens": {"total": 1}, "outputTokens": {"total": 1}}}]
        elif "call_id" in last_user or "answer from user" in all_text or tool_names == ["report"]:
            frames = [tool_call("report", {"content": "final report: " + last_user[:120].replace("\n", " "), "status": "done"}),
                      {"type": "finish", "finishReason": {"unified": "tool-calls", "raw": "tool-calls"}, "usage": {"inputTokens": {"total": 1}, "outputTokens": {"total": 1}}}]
        else:
            frames = [tool_call("invoke", {"resource_type": "workspace", "resource_id": "ws-e2e",
                                           "method": "exec", "args": {"cmd": "echo from-agent > agent.txt && cat agent.txt"}}),
                      {"type": "finish", "finishReason": {"unified": "tool-calls", "raw": "tool-calls"}, "usage": {"inputTokens": {"total": 1}, "outputTokens": {"total": 1}}}]
        self.send_response(200)
        self.send_header("content-type", "text/event-stream")
        self.end_headers()
        for f in frames:
            self.wfile.write(("data: " + json.dumps(f) + "\n\n").encode())
            self.wfile.flush()


if __name__ == "__main__":
    HTTPServer(("127.0.0.1", 18081), H).serve_forever()
