package transcript

import (
	"strings"
	"testing"
)

// A call agy makes through its call_mcp_tool is imported under the tool's own name.
func TestImportNamesMCPCalls(t *testing.T) {
	path := writeBrain(t, t.TempDir(), "conv-1", "transcript_full.jsonl",
		`{"step_index":0,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","created_at":"2026-12-01T10:00:01Z","content":"<USER_REQUEST>\ngo\n</USER_REQUEST>"}`,
		`{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","created_at":"2026-12-01T10:00:02Z","tool_calls":[{"name":"call_mcp_tool","args":{"ServerName":"\"vantaloom\"","ToolName":"\"vantaloom_exec\"","Arguments":"{\"command\":\"echo hi\"}"}}]}`,
		`{"step_index":2,"source":"MODEL","type":"GENERIC","status":"DONE","created_at":"2026-12-01T10:00:03Z","content":"hi"}`)
	_, _, rounds, err := ImportAntigravityTranscript(path)
	if err != nil || len(rounds) != 1 {
		t.Fatalf("%d rounds, %v", len(rounds), err)
	}
	for _, it := range rounds[0].GetItems() {
		if it.GetKind() == "tool" {
			if it.GetToolName() != "mcp_vantaloom_vantaloom_exec" || !strings.Contains(it.GetArgumentsJson(), `"command":"echo hi"`) || strings.Contains(it.GetArgumentsJson(), "ServerName") {
				t.Fatalf("imported as %s %s", it.GetToolName(), it.GetArgumentsJson())
			}
			return
		}
	}
	t.Fatal("the call is missing")
}
