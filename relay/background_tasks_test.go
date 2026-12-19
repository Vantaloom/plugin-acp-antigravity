package relay

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"vantaloom.dev/sdk/go/acp"
	"vantaloom.dev/sdk/go/proc"
)

func fileURL(p string) string {
	if runtime.GOOS == "windows" {
		return "file:///" + filepath.ToSlash(p)
	}
	return "file://" + p
}

// writeRows appends transcript rows the way agy writes them (one JSON object a line).
func writeRows(t *testing.T, path string, rows ...map[string]any) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	for _, row := range rows {
		raw, _ := json.Marshal(row)
		if _, err := f.Write(append(raw, '\n')); err != nil {
			t.Fatal(err)
		}
	}
}

// ask sends one host request through the relay's interceptor and returns its reply.
func ask(t *testing.T, r *Relay, out *syncBuf, id int, method string, params any) map[string]any {
	t.Helper()
	raw, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": id, "method": method, "params": params})
	if !r.interceptHostLine(append(raw, '\n')) {
		t.Fatalf("%s was not answered by the relay", method)
	}
	for _, m := range out.lines() {
		if n, _ := m["id"].(float64); int(n) == id {
			return m
		}
	}
	t.Fatalf("no reply to %s", method)
	return nil
}

// H8: agy's background commands are read from its transcript — the background-task result row starts one (command,
// log file), the SYSTEM_MESSAGE ends it (exit code: completed / failed; canceled: stopped) —, their output from the
// log, and stopping one ends its process in agy's tree. Other host lines go on to agy untouched.
func TestRelayAnswersAgyBackgroundCommands(t *testing.T) {
	root := t.TempDir()
	sid := "46194199-8710-4cb0-9430-c586eb70dca1"
	logs := filepath.Join(root, sid, ".system_generated", "logs")
	tasks := filepath.Join(root, sid, ".system_generated", "tasks")
	for _, d := range []string{logs, tasks} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	tr := filepath.Join(logs, "transcript.jsonl")
	log13 := filepath.Join(tasks, "task-13.log")
	if err := os.WriteFile(log13, []byte("Traceback (most recent call last):\r\n  boom\r\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	pingCmd := "ping -n 39 127.0.0.1"
	if runtime.GOOS != "windows" {
		pingCmd = "sleep 39"
	}
	start := func(n, command, at string) map[string]any {
		return map[string]any{"step_index": 1, "source": "MODEL", "type": "GENERIC", "status": "RUNNING", "created_at": at,
			"content": "Created At: " + at + "\nTool is running as a background task with task id: " + sid + "/task-" + n +
				"\nTask Description: " + command + "\nTask logs are available at: " + fileURL(filepath.Join(tasks, "task-"+n+".log"))}
	}
	writeRows(t, tr,
		map[string]any{"step_index": 0, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "created_at": "2026-12-10T19:50:40Z"},
		start("13", "python build.py", "2026-12-10T19:50:43Z"),
		start("30", "xelatex test.tex | Select-Object -Last 25", "2026-12-10T19:51:53Z"),
		start("31", pingCmd, "2026-12-10T19:52:00Z"),
	)

	out := &syncBuf{}
	r := New(out, []string{root})
	res := ask(t, r, out, 1, acp.MethodVantaloomTasksList, acp.AgentTasksListParams{SessionID: sid})
	raw, _ := json.Marshal(res["result"])
	var list acp.AgentTasksListResult
	_ = json.Unmarshal(raw, &list)
	if len(list.Tasks) != 3 || list.Tasks[0].ID != sid+"/task-13" || list.Tasks[0].Command != "python build.py" || !list.Tasks[0].Running ||
		!list.Tasks[0].HasOutput || list.Tasks[0].StartedAtUnixMs != time.Date(2026, 12, 10, 19, 50, 43, 0, time.UTC).UnixMilli() {
		t.Fatalf("started: %+v", list.Tasks)
	}

	// Ends come later in the same transcript (read on from where the relay stopped).
	writeRows(t, tr,
		map[string]any{"step_index": 28, "source": "SYSTEM", "type": "SYSTEM_MESSAGE", "status": "DONE", "created_at": "2026-12-10T19:51:48Z",
			"content": "<SYSTEM_MESSAGE>\n[Message] sender=" + sid + "/task-13 content=Task id \"" + sid + "/task-13\" finished with result:\nDuration: 1m1s\nCommand exited with code 1.\n\nCommand output:\n..."},
		map[string]any{"step_index": 37, "source": "MODEL", "type": "GENERIC", "status": "DONE", "created_at": "2026-12-10T19:52:24Z",
			"content": "Created At: x\nTask \"" + sid + "/task-30\" cancelled."},
	)
	res = ask(t, r, out, 2, acp.MethodVantaloomTasksList, acp.AgentTasksListParams{SessionID: sid})
	raw, _ = json.Marshal(res["result"])
	_ = json.Unmarshal(raw, &list)
	if list.Tasks[0].Running || list.Tasks[0].Status != "failed" || list.Tasks[1].Status != "stopped" || !list.Tasks[2].Running {
		t.Fatalf("ended: %+v", list.Tasks)
	}

	res = ask(t, r, out, 3, acp.MethodVantaloomTasksOutput, acp.AgentTaskOutputParams{SessionID: sid, TaskID: sid + "/task-13"})
	raw, _ = json.Marshal(res["result"])
	var text acp.AgentTaskOutputResult
	_ = json.Unmarshal(raw, &text)
	if text.Text != "Traceback (most recent call last):\n  boom\n" {
		t.Fatalf("output: %+v (%v)", text, res["error"])
	}
	if res = ask(t, r, out, 4, acp.MethodVantaloomTasksOutput, acp.AgentTaskOutputParams{SessionID: sid, TaskID: sid + "/task-30"}); res["error"] == nil {
		t.Fatal("a log that is not there is an error, not empty output")
	}

	// Stopping: the command's process below agy (here: below this test) is ended.
	spec := proc.Spec{Path: "cmd.exe", Args: []string{"/d", "/c", pingCmd}}
	if runtime.GOOS != "windows" {
		spec = proc.Spec{Path: "sh", Args: []string{"-c", pingCmd}}
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	mp, err := proc.Start(ctx, spec)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = mp.KillTree() }()
	r.agyPID = os.Getpid()
	time.Sleep(300 * time.Millisecond)
	res = ask(t, r, out, 5, acp.MethodVantaloomTasksStop, acp.AgentTasksStopParams{SessionID: sid, TaskID: sid + "/task-31"})
	if res["error"] != nil {
		t.Fatalf("stop: %v", res["error"])
	}
	select {
	case <-mp.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("the command still runs")
	}
	res = ask(t, r, out, 6, acp.MethodVantaloomTasksList, acp.AgentTasksListParams{SessionID: sid})
	raw, _ = json.Marshal(res["result"])
	_ = json.Unmarshal(raw, &list)
	if list.Tasks[2].Running || list.Tasks[2].Status != "stopped" {
		t.Fatalf("after stop: %+v", list.Tasks[2])
	}

	// Anything else goes to agy as it was.
	var toAgy strings.Builder
	prompt := `{"jsonrpc":"2.0","id":9,"method":"session/prompt","params":{"sessionId":"` + sid + `","prompt":[{"type":"text","text":"say _vantaloom/tasks/list"}]}}` + "\n"
	r.PumpHost(strings.NewReader(prompt), &toAgy)
	if toAgy.String() != prompt {
		t.Fatalf("forwarded: %q", toAgy.String())
	}
}

func TestFileURLPathForDarwinLinuxAndWindows(t *testing.T) {
	if got := fileURLPathForOS("darwin", "file:///Users/alice/Library/Application%20Support/Antigravity/task-1.log"); got != "/Users/alice/Library/Application Support/Antigravity/task-1.log" {
		t.Fatalf("darwin file URL = %q", got)
	}
	if got := fileURLPathForOS("linux", "file:///home/alice/.gemini/antigravity/brain/conv-1/task-2.log"); got != "/home/alice/.gemini/antigravity/brain/conv-1/task-2.log" {
		t.Fatalf("linux file URL = %q", got)
	}
	if got := fileURLPathForOS("windows", "file:///C:/Users/Alice/.gemini/task-3.log"); got != "C:/Users/Alice/.gemini/task-3.log" {
		t.Fatalf("windows file URL = %q", got)
	}
}
