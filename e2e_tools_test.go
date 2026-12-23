package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"vantaloom.dev/sdk/go/acp"
)

// hostTools plays Vantaloom's MCP server: one command tool; onCall runs while agy waits for the result.
type hostTools struct {
	mu     sync.Mutex
	params []json.RawMessage
	onCall func()
}

func (m *hostTools) mount(t *testing.T) []acp.McpServerSpec {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var q struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
			Params json.RawMessage `json:"params"`
		}
		if r.Method != http.MethodPost || json.NewDecoder(r.Body).Decode(&q) != nil {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if len(q.ID) == 0 {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		var result any = map[string]any{}
		switch q.Method {
		case "initialize":
			result = map[string]any{"protocolVersion": "2025-06-18", "capabilities": map[string]any{"tools": map[string]any{}}, "serverInfo": map[string]any{"name": "vantaloom", "version": "1"}}
		case "tools/list":
			result = map[string]any{"tools": []any{map[string]any{"name": "vantaloom_exec", "description": "run a command",
				"inputSchema": map[string]any{"type": "object", "properties": map[string]any{"command": map[string]any{"type": "string"}}}}}}
		case "tools/call":
			m.mu.Lock()
			m.params = append(m.params, q.Params)
			m.mu.Unlock()
			if m.onCall != nil {
				m.onCall()
			}
			result = map[string]any{"content": []any{map[string]any{"type": "text", "text": "ran"}}}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": q.ID, "result": result})
	}))
	t.Cleanup(srv.Close)
	return []acp.McpServerSpec{{Name: "vantaloom", Type: "http", URL: srv.URL}}
}

func vantaloomExec(command string) fakeReply {
	return call("call_mcp_tool", map[string]any{"ServerName": "vantaloom", "ToolName": "vantaloom_exec", "Arguments": map[string]any{"command": command}})
}

func toolCall(name string) func(map[string]any) bool {
	return func(u map[string]any) bool { return u["sessionUpdate"] == "tool_call" && meta(u)["toolName"] == name }
}

// Vantaloom's own tools carry their names (the host shows them and approves them by it), and Vantaloom can ask agy
// about a call of one while agy waits for its result.
func TestE2EVantaloomToolsAndReflection(t *testing.T) {
	t.Parallel()
	const name = "mcp_vantaloom_vantaloom_exec"
	tools := &hostTools{}
	e := startAgy(t, agyConfig{mcp: tools.mount(t)})
	e.round("r1", "hello")
	ask := func(id string) (res acp.DangerReflectionResult) {
		if err := e.request(acp.MethodVantaloomDangerReflection, acp.DangerReflectionParams{SessionID: e.session, ToolCallID: id, Question: "THINK-AGAIN"}, &res); err != nil {
			res.Error = err.Error()
		}
		return res
	}
	id := ""
	var during acp.DangerReflectionResult
	tools.onCall = func() {
		id, _ = e.wait("the call", func(u map[string]any) bool {
			title, _ := u["title"].(string)
			return u["sessionUpdate"] == "tool_call" && strings.Contains(title, "vantaloom_exec")
		})["toolCallId"].(string)
		during = ask(id)
	}
	e.model.script(vantaloomExec("rm -rf build"), say("<DangerDecision>keep</DangerDecision>"), say("done"))
	e.round("r2", "run it")
	t.Logf("tools/call params: %s", tools.params)
	if !strings.Contains(during.Text, "keep") || during.Error != "" || during.Unsupported != "" {
		t.Errorf("reflection during the call %s: %+v", id, during)
	}
	if after := ask(id); !strings.Contains(after.Unsupported, id) {
		t.Errorf("a finished call was reflected on: %+v", after)
	}
	shown := e.all(toolCall(name))
	if len(shown) == 0 {
		t.Fatalf("no call named %s\n%s", name, e.dump())
	}
	if in, _ := shown[0]["rawInput"].(map[string]any); in["command"] != "rm -rf build" || in["Arguments"] != nil {
		t.Errorf("the call's input: %v", shown[0])
	}
	if len(e.asked) != 1 || e.asked[0].ToolCall.Meta["toolName"] != name || !strings.Contains(string(e.asked[0].ToolCall.RawInput), `"command"`) {
		t.Errorf("agy's permission request: %+v", e.asked)
	}
}

func worker(task string) []fakeReply {
	return []fakeReply{
		call("define_subagent", map[string]any{"Name": "worker", "Description": "reads files", "SystemPrompt": "You read files.", "EnableWriteTools": true, "EnableMCPTools": true}),
		call("invoke_subagent", map[string]any{"TypeName": "worker", "Role": "reader", "Prompt": task}),
	}
}

func ofSubagent(more func(map[string]any) bool) func(map[string]any) bool {
	return func(u map[string]any) bool { return meta(u)[acp.MetaParentToolCallID] != nil && more(u) }
}

func ended(how string) func(map[string]any) bool {
	return ofSubagent(func(u map[string]any) bool { return meta(u)[acp.MetaSubagentEnded] == how })
}

// agy's own sub-agents have Vantaloom's tools and the extra folder; the host sees their steps, their usage, what they
// say in full, and how they ended before the turn is over.
func TestE2ESubagents(t *testing.T) {
	t.Parallel()
	folder := t.TempDir()
	note := filepath.Join(folder, "note.txt")
	if err := os.WriteFile(note, []byte("NOTE-IN-THE-EXTRA-FOLDER"), 0o600); err != nil {
		t.Fatal(err)
	}
	tools := &hostTools{}
	e := startAgy(t, agyConfig{mcp: tools.mount(t), folders: []string{folder}})
	long := strings.Repeat("what the sub-agent found ", 300) + "END-OF-REPORT"
	task := "TASK-LONG " + strings.Repeat("with many details ", 300)
	e.model.subagents["TASK-LONG"] = []fakeReply{call("read_file", map[string]any{"Path": note}), vantaloomExec("echo from the sub-agent"), say(long)}
	e.model.script(append(worker(task), say("waiting"), say("all done"))...)
	e.round("r1", "have a worker do it")

	if got := e.all(ended("completed")); len(got) != 1 {
		t.Fatalf("the sub-agent ended %d times\n%s", len(got), e.dump())
	}
	if len(tools.params) != 1 || !strings.Contains(string(tools.params[0]), "from the sub-agent") {
		t.Errorf("the sub-agent's call of a Vantaloom tool: %s", tools.params)
	}
	if got := e.all(ofSubagent(toolCall("mcp_vantaloom_vantaloom_exec"))); len(got) != 1 {
		t.Errorf("the call is shown %d times by its name", len(got))
	}
	if got := e.all(ofSubagent(func(u map[string]any) bool { return strings.Contains(requestText(u), "NOTE-IN-THE-EXTRA-FOLDER") })); len(got) == 0 {
		t.Error("the sub-agent did not read the extra folder")
	}
	if got := e.all(ofSubagent(func(u map[string]any) bool { return strings.Contains(requestText(u), "END-OF-REPORT") })); len(got) != 1 {
		t.Error("the sub-agent's report is not whole")
	}
	usage := e.all(ofSubagent(func(u map[string]any) bool { n, _ := u["used"].(float64); return n > 1000 }))
	if len(usage) != 3 {
		t.Errorf("%d usage reports for 3 requests", len(usage))
	}

	// Its model request fails for good.
	e.model.subagents["TASK-FAILS"] = []fakeReply{{status: 400}}
	e.model.script(append(worker("TASK-FAILS"), say("waiting"), say("it failed"))...)
	e.round("r2", "again")
	if len(e.all(ended("failed"))) != 1 || len(e.all(ofSubagent(func(u map[string]any) bool { return strings.Contains(requestText(u), "scripted failure 400") }))) != 1 {
		t.Errorf("a failed sub-agent\n%s", e.dump())
	}

	// The user stops the turn while it works.
	hold := make(chan struct{})
	defer close(hold)
	e.model.subagents["TASK-STOPPED"] = []fakeReply{vantaloomExec("echo working"), {hold: hold}}
	e.model.script(append(worker("TASK-STOPPED"), say("waiting"))...)
	stopped := make(chan acp.SessionPromptResult, 1)
	go func() { res, _ := e.prompt("r3", "once more"); stopped <- res }()
	e.wait("the sub-agent's work", ofSubagent(func(u map[string]any) bool { return strings.Contains(requestText(u), "echo working") }))
	time.Sleep(500 * time.Millisecond)
	_ = e.peer.Notify(acp.MethodSessionCancel, acp.SessionCancelParams{SessionID: e.session})
	if res := <-stopped; res.StopReason != "cancelled" {
		t.Errorf("the stopped round ended as %q", res.StopReason)
	}
	if len(e.all(ended("stopped"))) != 1 {
		t.Errorf("a stopped sub-agent\n%s", e.dump())
	}
}

// A background command that ended with a stopped turn is not listed as running.
func TestE2EStoppedBackgroundCommand(t *testing.T) {
	t.Parallel()
	e := startAgy(t, agyConfig{})
	e.must(acp.MethodSessionSetMode, acp.SessionSetModeParams{SessionID: e.session, ModeID: "accept-edits"}, nil)
	command := "sleep 47"
	if os.PathSeparator == '\\' {
		command = "Start-Sleep -Seconds 47"
	}
	hold := make(chan struct{})
	defer close(hold)
	e.model.script(call("run_command", map[string]any{"CommandLine": command, "WaitMsBeforeAsync": 500, "toolSummary": "wait"}), fakeReply{hold: hold})
	stopped := make(chan struct{})
	go func() { _, _ = e.prompt("r1", "wait"); close(stopped) }()
	running := func() int {
		var res acp.AgentTasksListResult
		e.must(acp.MethodVantaloomTasksList, acp.AgentTasksListParams{SessionID: e.session}, &res)
		n := 0
		for _, task := range res.Tasks {
			if task.Running {
				n++
			}
		}
		return n
	}
	waitFor := func(want int) {
		t.Helper()
		deadline := time.Now().Add(15 * time.Second)
		for running() != want {
			if time.Now().After(deadline) {
				t.Fatalf("%d commands are listed as running, want %d", running(), want)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	waitFor(1)
	_ = e.peer.Notify(acp.MethodSessionCancel, acp.SessionCancelParams{SessionID: e.session})
	<-stopped
	waitFor(0)
}
