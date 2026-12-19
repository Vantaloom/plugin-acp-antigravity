package relay

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"vantaloom.dev/sdk/go/acp"
)

type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuf) lines() []map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []map[string]any
	for _, l := range strings.Split(strings.TrimSpace(s.b.String()), "\n") {
		var m map[string]any
		if json.Unmarshal([]byte(l), &m) == nil {
			out = append(out, m)
		}
	}
	return out
}

func updateOf(m map[string]any) map[string]any {
	p, _ := m["params"].(map[string]any)
	u, _ := p["update"].(map[string]any)
	return u
}

// agy's tool rows get their name where the host reads it; every other line passes through untouched.
func TestRelayNamesAgyTools(t *testing.T) {
	out := &syncBuf{}
	r := New(out, nil)
	plain := `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"hi \"name\""}}}}` + "\n"
	tool := `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s","update":{"sessionUpdate":"tool_call","toolCallId":"c1","name":"run_command","status":"in_progress","kind":"other","title":"Run run_command","rawInput":{"CommandLine":"echo 1"}}}}` + "\n"
	// A sub-agent's call shown on the caller's session (waiting for approval) is left to the mirror; the caller's own
	// calls stay, whatever their id looks like.
	subCall := `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"a3512f27-71f4-4b83-b5bc-eb8073b1defd","update":{"sessionUpdate":"tool_call","toolCallId":"e7093314-b7cc-45c2-8b41-3b0457d68911:call_5","name":"run_command","status":"pending","kind":"execute","title":"echo sub-hello"}}}` + "\n"
	ownCall := `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"a3512f27-71f4-4b83-b5bc-eb8073b1defd","update":{"sessionUpdate":"tool_call_update","toolCallId":"a3512f27-71f4-4b83-b5bc-eb8073b1defd:call_6","name":"read_file","status":"completed"}}}` + "\n"
	r.Pump(context.Background(), strings.NewReader(plain+tool+subCall+ownCall))
	got := out.b.String()
	if !strings.HasPrefix(got, plain) {
		t.Fatalf("a plain line changed: %q", got)
	}
	lines := out.lines()
	if len(lines) != 3 || strings.Contains(got, "e7093314") {
		t.Fatalf("lines: %v", lines)
	}
	meta, _ := updateOf(lines[1])["_meta"].(map[string]any)
	if meta["toolName"] != "run_command" {
		t.Fatalf("tool name: %v", lines[1])
	}
	if meta, _ := updateOf(lines[2])["_meta"].(map[string]any); meta["toolName"] != "read_file" {
		t.Fatalf("the caller's own call: %v", lines[2])
	}
}

// G9: a sub-agent agy launched is found by its transcript (sender = the caller, content = the task) and streamed as
// the dispatch's sub-agent updates: its tool call with decoded arguments, the call's result, its reply, its end.
func TestRelayMirrorsAgySubagent(t *testing.T) {
	root := filepath.Join(t.TempDir(), "brain")
	const caller, sub = "caller-1", "sub-1"
	if err := os.MkdirAll(filepath.Join(root, caller), 0o755); err != nil {
		t.Fatal(err)
	}
	// Another conversation of the same caller with a different task must not be taken.
	other := transcriptPath(root, "other-1")
	_ = os.MkdirAll(filepath.Dir(other), 0o755)
	_ = os.WriteFile(other, []byte(`{"step_index":0,"source":"SYSTEM","type":"SYSTEM_MESSAGE","status":"DONE","content":"[Message] sender=caller-1 priority=MESSAGE_PRIORITY_HIGH content=SOMETHING ELSE\n</SYSTEM_MESSAGE>"}`+"\n"), 0o644)

	out := &syncBuf{}
	r := New(out, []string{filepath.Join(t.TempDir(), "elsewhere"), root})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dispatch := `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"caller-1","update":{"sessionUpdate":"tool_call_update","toolCallId":"call_3","name":"invoke_subagent","status":"completed","kind":"other","title":"Run invoke_subagent","rawInput":{"Prompt":"SUB-TASK: run echo sub-hello and report.","Role":"Echo Helper","TypeName":"echoer"}}}}` + "\n"
	r.Pump(ctx, strings.NewReader(dispatch))

	// The sub-agent's transcript appears after the dispatch (as with agy), step by step.
	path := transcriptPath(root, sub)
	_ = os.MkdirAll(filepath.Dir(path), 0o755)
	steps := `{"step_index":0,"source":"SYSTEM","type":"SYSTEM_MESSAGE","status":"DONE","content":"<SYSTEM_MESSAGE>\n[Message] timestamp=2026-12-10T17:42:04Z sender=caller-1 priority=MESSAGE_PRIORITY_HIGH content=SUB-TASK: run echo sub-hello and report.\n</SYSTEM_MESSAGE>"}
{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","model":"m1","tool_calls":[{"name":"run_command","args":{"CommandLine":"\"echo sub-hello\"","WaitMsBeforeAsync":"3000","toolSummary":"\"echo\""}}]}
{"step_index":2,"source":"MODEL","type":"GENERIC","status":"DONE","content":"Command exited with code 0.\n\nCommand output:\nsub-hello\r\n"}
{"step_index":3,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","model":"m1","content":"sub-finished"}
`
	time.Sleep(100 * time.Millisecond)
	if err := os.WriteFile(path, []byte(steps), 0o644); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(10 * time.Second)
	for {
		var subUpdates []map[string]any
		for _, l := range out.lines() {
			u := updateOf(l)
			if meta, _ := u["_meta"].(map[string]any); meta[acp.MetaParentToolCallID] == "call_3" {
				subUpdates = append(subUpdates, u)
			}
		}
		if n := len(subUpdates); n > 0 {
			if meta, _ := subUpdates[n-1]["_meta"].(map[string]any); meta[acp.MetaSubagentEnded] == "completed" {
				if n != 4 {
					t.Fatalf("updates: %v", subUpdates)
				}
				call, result, reply := subUpdates[0], subUpdates[1], subUpdates[2]
				in, _ := call["rawInput"].(map[string]any)
				if call["sessionUpdate"] != "tool_call" || call["title"] != "run_command" || in["CommandLine"] != "echo sub-hello" || in["WaitMsBeforeAsync"] != float64(3000) {
					t.Fatalf("call: %v", call)
				}
				if result["sessionUpdate"] != "tool_call_update" || result["toolCallId"] != call["toolCallId"] || result["status"] != "completed" ||
					!strings.Contains(mustJSON(result["content"]), "sub-hello") {
					t.Fatalf("result: %v", result)
				}
				if reply["sessionUpdate"] != "agent_message_chunk" || !strings.Contains(mustJSON(reply["content"]), "sub-finished") {
					t.Fatalf("reply: %v", reply)
				}
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("no end; got %v", out.lines())
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// A sub-agent killed by its caller (manage_subagents) ends as stopped: its running step is CANCELED and nothing follows.
func TestRelayEndsAKilledAgySubagent(t *testing.T) {
	root := filepath.Join(t.TempDir(), "brain")
	_ = os.MkdirAll(filepath.Join(root, "caller-1"), 0o755)
	path := transcriptPath(root, "sub-1")
	_ = os.MkdirAll(filepath.Dir(path), 0o755)
	_ = os.WriteFile(path, []byte(`{"step_index":0,"source":"SYSTEM","type":"SYSTEM_MESSAGE","status":"DONE","content":"[Message] sender=caller-1 priority=MESSAGE_PRIORITY_HIGH content=SUB-TASK: wait.\n</SYSTEM_MESSAGE>"}
{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","tool_calls":[{"name":"run_command","args":{"CommandLine":"\"Start-Sleep -Seconds 40\""}}]}
{"step_index":2,"source":"MODEL","type":"GENERIC","status":"CANCELED","content":"Step was canceled"}
`), 0o644)
	out := &syncBuf{}
	r := New(out, []string{root})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r.Pump(ctx, strings.NewReader(`{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"caller-1","update":{"sessionUpdate":"tool_call_update","toolCallId":"call_3","name":"invoke_subagent","status":"completed","rawInput":{"Prompt":"SUB-TASK: wait.","Role":"Sleeper","TypeName":"sleeper"}}}}`+"\n"))
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		for _, l := range out.lines() {
			if meta, _ := updateOf(l)["_meta"].(map[string]any); meta[acp.MetaSubagentEnded] != nil {
				if meta[acp.MetaSubagentEnded] != "stopped" {
					t.Fatalf("ended as %v", meta[acp.MetaSubagentEnded])
				}
				return
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("no end: %v", out.lines())
}

func mustJSON(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}
