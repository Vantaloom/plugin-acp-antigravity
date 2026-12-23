package main

// End-to-end harness: a real agy (VTL_AGY_E2E_BIN) behind this plugin's relay, started the way the adapter starts it
// for a gateway, a scripted OpenAI-compatible model server, and a fake host. agy runs on a home folder of the test's
// own and cannot reach anything but the model server; no login is needed on this track. Without agy the tests skip.

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"vantaloom.dev/sdk/go/acp"
	"vantaloom.dev/sdk/go/proc"
)

// The relay is this program with a flag: the test binary runs it too.
func TestMain(m *testing.M) {
	if runRelayIfAsked() {
		return
	}
	os.Exit(m.Run())
}

const summaryMark = "SUMMARY-MARK-"

type fakeCall struct {
	name string
	args map[string]any
}

type fakeReply struct {
	text    string
	call    *fakeCall
	status  int           // non-zero: answer with this HTTP status
	refusal string        // what it says with it
	cut     bool          // the connection breaks in the middle of the text
	broken  string        // after the text, an error event with these words (the gateway's own way to say it)
	hold    chan struct{} // answer when this closes
}

func call(name string, args map[string]any) fakeReply { return fakeReply{call: &fakeCall{name, args}} }

func say(text string) fakeReply { return fakeReply{text: text} }

// fakeModel answers each conversation from its own script: the main one, and a sub-agent's by a word of its task.
type fakeModel struct {
	srv *httptest.Server

	mu        sync.Mutex
	steps     []fakeReply
	subagents map[string][]fakeReply
	summary   string // the text of a summary after its mark
	summaries int
	failing   *fakeReply // every request gets this
	window    int        // a longer request is refused, as an OpenAI-compatible server does
	requests  []map[string]any
}

func newFakeModel(t *testing.T) *fakeModel {
	m := &fakeModel{subagents: map[string][]fakeReply{}, summary: "go on with the rest"}
	m.srv = httptest.NewServer(http.HandlerFunc(m.serve))
	t.Cleanup(m.srv.Close)
	return m
}

func (m *fakeModel) script(steps ...fakeReply) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.steps = steps
}

func (m *fakeModel) fail(f *fakeReply) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.failing = f
}

func requestText(req map[string]any) string {
	raw, _ := json.Marshal(req)
	return string(raw)
}

func requestTokens(req map[string]any) int { return len(requestText(req)) / 4 }

func isSummaryRequest(req map[string]any) bool {
	msgs, _ := req["messages"].([]any)
	if len(msgs) == 0 {
		return false
	}
	raw, _ := json.Marshal(msgs[len(msgs)-1])
	return strings.Contains(string(raw), "text response for the context summary") || strings.Contains(string(raw), "Wrap your response in ") ||
		strings.Contains(string(raw), "summary") && strings.Contains(string(raw), "Follow any instructions in their latest message")
}

func (m *fakeModel) next(req map[string]any) fakeReply {
	if tools, _ := req["tools"].([]any); len(tools) == 0 {
		return say("title") // agy names the conversation
	}
	m.requests = append(m.requests, req)
	if m.failing != nil {
		return *m.failing
	}
	if n := requestTokens(req); m.window > 0 && n > m.window {
		return fakeReply{status: 400, refusal: fmt.Sprintf("This model's maximum context length is %d tokens. However, your messages resulted in %d tokens.", m.window, n)}
	}
	if isSummaryRequest(req) {
		m.summaries++
		return say(fmt.Sprintf("<summary>\n%s%d: %s\n</summary>", summaryMark, m.summaries, m.summary))
	}
	msgs, _ := req["messages"].([]any)
	for word, steps := range m.subagents {
		// The task is a sub-agent's first message; the caller only has it in a call further on.
		if len(msgs) > 1 && strings.Contains(requestText(map[string]any{"m": msgs[1]}), "content="+word) {
			if len(steps) == 0 {
				return say("sub-agent done")
			}
			m.subagents[word] = steps[1:]
			return steps[0]
		}
	}
	if len(m.steps) == 0 {
		return say("ok")
	}
	step := m.steps[0]
	m.steps = m.steps[1:]
	return step
}

func (m *fakeModel) serve(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if r.Method == http.MethodGet {
		_ = json.NewEncoder(w).Encode(map[string]any{"object": "list", "data": []any{}, "list": agyModelList()})
		return
	}
	var req map[string]any
	_ = json.NewDecoder(r.Body).Decode(&req)
	m.mu.Lock()
	rep := m.next(req)
	n := len(m.requests)
	m.mu.Unlock()
	if rep.status != 0 {
		w.WriteHeader(rep.status)
		if rep.refusal == "" {
			rep.refusal = fmt.Sprintf("scripted failure %d", rep.status)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{"message": rep.refusal, "type": "server_error"}})
		return
	}
	if rep.hold != nil {
		select {
		case <-rep.hold:
		case <-r.Context().Done():
			return
		}
	}
	w.Header().Set("Content-Type", "text/event-stream")
	chunk := func(delta map[string]any, finish any, extra map[string]any) {
		c := map[string]any{"id": "c", "object": "chat.completion.chunk", "model": req["model"], "choices": []any{map[string]any{"index": 0, "delta": delta, "finish_reason": finish}}}
		for k, v := range extra {
			c[k] = v
		}
		raw, _ := json.Marshal(c)
		_, _ = fmt.Fprintf(w, "data: %s\n\n", raw)
		w.(http.Flusher).Flush()
	}
	chunk(map[string]any{"role": "assistant", "content": rep.text}, nil, nil)
	if rep.cut {
		panic(http.ErrAbortHandler)
	}
	if rep.broken != "" {
		raw, _ := json.Marshal(map[string]any{"error": map[string]any{"message": rep.broken, "type": "server_error", "code": "server_error"}})
		_, _ = fmt.Fprintf(w, "data: %s\n\n", raw)
		return
	}
	finish := "stop"
	if rep.call != nil {
		args, _ := json.Marshal(rep.call.args)
		finish = "tool_calls"
		chunk(map[string]any{"tool_calls": []any{map[string]any{"index": 0, "id": fmt.Sprintf("call_%d", n), "type": "function",
			"function": map[string]any{"name": rep.call.name, "arguments": string(args)}}}}, nil, nil)
	}
	in := requestTokens(req)
	chunk(map[string]any{}, finish, map[string]any{"usage": map[string]any{"prompt_tokens": in, "completion_tokens": 20, "total_tokens": in + 20}})
	_, _ = io.WriteString(w, "data: [DONE]\n\n")
}

// last is the newest request of the main conversation that is no summary.
func (m *fakeModel) last(t *testing.T) map[string]any {
	t.Helper()
	m.mu.Lock()
	defer m.mu.Unlock()
	for i := len(m.requests) - 1; i >= 0; i-- {
		if !isSummaryRequest(m.requests[i]) {
			return m.requests[i]
		}
	}
	t.Fatal("the model was never asked")
	return nil
}

func (m *fakeModel) count() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.requests)
}

func (e *agyTest) waitRequests(n int) {
	e.t.Helper()
	for deadline := time.Now().Add(30 * time.Second); e.model.count() < n; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			e.t.Fatalf("the model was asked %d times, not %d\n%s", e.model.count(), n, e.dump())
		}
	}
}

type agyTest struct {
	t       *testing.T
	model   *fakeModel
	relay   *proc.ManagedProcess
	peer    *acp.Peer
	session string
	work    string
	caps    *acp.AgentCapabilities

	mu       sync.Mutex
	updates  []map[string]any
	asked    []acp.RequestPermissionParams
	inbox    []string // handed over at the next step
	onAsk    func(acp.RequestPermissionParams)
	stranger string // an update of a session the host does not know
}

func agyModelList() []any {
	return []any{map[string]any{"modelId": "fake-1", "displayName": "fake-1", "maxTokens": 200000, "maxOutputTokens": 16384, "supportsThinking": true}}
}

type agyConfig struct {
	compactAt  int // agy compacts by itself at this many tokens
	folders    []string
	mcp        []acp.McpServerSpec
	window     int  // the model takes this many tokens; agy is told 200000
	listSource bool // agy gets its model list from the gateway
	official   bool // agy decides where its files are, as on the user's own account
}

func startAgy(t *testing.T, cfg agyConfig) *agyTest {
	t.Helper()
	bin := strings.TrimSpace(os.Getenv("VTL_AGY_E2E_BIN"))
	if bin == "" {
		t.Skip("VTL_AGY_E2E_BIN is not set (path of an agy executable)")
	}
	e := &agyTest{t: t, model: newFakeModel(t), work: t.TempDir()}
	e.model.window = cfg.window
	home := t.TempDir()
	gemini := filepath.Join(home, ".gemini")
	if err := os.MkdirAll(filepath.Join(gemini, "config"), 0o700); err != nil {
		t.Fatal(err)
	}
	gateway := map[string]any{"enabled": true, "url": e.model.srv.URL, "wireProtocol": "openai", "apiKey": "test"}
	models := map[string]any{"defaultModelId": "fake-1", "list": agyModelList()}
	if cfg.listSource {
		models = map[string]any{"defaultModelId": "fake-1", "listSource": e.model.srv.URL + "/v1/models?format=antigravity"}
	}
	raw, _ := json.Marshal(map[string]any{"gateway": gateway, "models": models})
	if err := os.WriteFile(filepath.Join(gemini, "config", "config.json"), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	args := []string{flagRelayAgyStdio, bin, "acp", "--stdio", "--disable-telemetry", "--cloud_code_endpoint", "http://127.0.0.1:9"}
	if !cfg.official {
		args = append(args, "--gemini-dir", gemini, "--app-data-dir", "antigravity-cli")
	}
	for _, f := range cfg.folders {
		args = append(args, "--add-dir", f)
	}
	env := []string{
		"USERPROFILE=" + home, "HOME=" + home, "APPDATA=" + filepath.Join(home, "AppData", "Roaming"), "LOCALAPPDATA=" + filepath.Join(home, "AppData", "Local"),
		"HTTPS_PROXY=http://127.0.0.1:9", "HTTP_PROXY=http://127.0.0.1:9", "ALL_PROXY=http://127.0.0.1:9", "NO_PROXY=127.0.0.1,localhost",
		"AGY_CLI_DISABLE_AUTO_UPDATE=true", "AGY_CLI_FORCE_FILE_TOKEN_STORAGE=true",
		"AGY_LLM_GATEWAY_ENABLED=true", "AGY_LLM_GATEWAY_URL=" + e.model.srv.URL, "AGY_LLM_GATEWAY_WIRE_PROTOCOL=openai", "AGY_LLM_GATEWAY_API_KEY=test",
	}
	if cfg.compactAt > 0 {
		env = append(env, fmt.Sprintf("AGY_CLI_AUTO_COMPACT_OVERRIDE=%d", cfg.compactAt))
	}
	for _, k := range []string{"PATH", "SystemRoot", "SystemDrive", "ComSpec", "PATHEXT", "TEMP", "TMP", "WINDIR", "ProgramFiles", "TMPDIR", "LANG"} {
		if v := os.Getenv(k); v != "" {
			env = append(env, k+"="+v)
		}
	}
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	ctx, cancel := context.WithCancel(context.Background())
	e.relay, err = proc.Start(ctx, proc.Spec{Path: self, Args: args, Env: env, Dir: e.work, Stdin: inR, Stdout: outW, Stderr: testLog{t}})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	go func() { <-e.relay.Done(); _ = outW.Close() }()
	e.peer = acp.NewPeerWithOptions(outR, inW, acp.PeerOptions{MaxFrameBytes: acp.DefaultMaxFrameBytes})
	e.register()
	go func() { _ = e.peer.Serve(ctx) }()
	t.Cleanup(func() {
		_ = inW.Close()
		select {
		case <-e.relay.Done():
		case <-time.After(10 * time.Second):
			t.Error("the relay did not end when the host closed its side")
			_ = proc.KillProcessTree(e.relay.PID())
			<-e.relay.Done()
		}
		cancel()
		if e.stranger != "" {
			t.Errorf("the host got an update of a session it does not know: %s", e.stranger)
		}
	})
	var hello acp.InitializeResult
	e.must(acp.MethodInitialize, acp.InitializeParams{ProtocolVersion: acp.V1ProtocolVersion(), ClientCapabilities: acp.DefaultV1ClientCapabilities()}, &hello)
	e.caps = hello.AgentCapabilities
	var res acp.SessionNewResult
	e.must(acp.MethodSessionNew, acp.SessionNewParams{Cwd: e.work, McpServers: append([]acp.McpServerSpec{}, cfg.mcp...)}, &res)
	e.mu.Lock()
	e.session = res.SessionID
	e.mu.Unlock()
	return e
}

type testLog struct{ t *testing.T }

func (l testLog) Write(p []byte) (int, error) {
	if os.Getenv("VTL_AGY_E2E_LOG") != "" {
		_, _ = os.Stderr.Write(p)
	}
	return len(p), nil
}

func (e *agyTest) register() {
	e.peer.OnNotify(acp.MethodSessionUpdate, func(_ context.Context, raw json.RawMessage) {
		var n struct {
			SessionID string         `json:"sessionId"`
			Update    map[string]any `json:"update"`
		}
		_ = json.Unmarshal(raw, &n)
		e.mu.Lock()
		defer e.mu.Unlock()
		if e.session != "" && n.SessionID != e.session {
			e.stranger = string(raw)
			return
		}
		e.updates = append(e.updates, n.Update)
	})
	e.peer.Handle(acp.MethodSessionRequestPermission, func(_ context.Context, raw json.RawMessage) (any, error) {
		var p acp.RequestPermissionParams
		_ = json.Unmarshal(raw, &p)
		e.mu.Lock()
		e.asked = append(e.asked, p)
		onAsk := e.onAsk
		e.mu.Unlock()
		if onAsk != nil {
			onAsk(p)
		}
		for _, o := range p.Options {
			if o.Kind == "allow_once" {
				return acp.RequestPermissionResult{Outcome: acp.PermissionOutcome{Outcome: "selected", OptionID: o.OptionID}}, nil
			}
		}
		return acp.RequestPermissionResult{Outcome: acp.PermissionOutcome{Outcome: "cancelled"}}, nil
	})
	e.peer.Handle(acp.MethodVantaloomInboxTake, func(_ context.Context, raw json.RawMessage) (any, error) {
		e.mu.Lock()
		defer e.mu.Unlock()
		if len(e.inbox) == 0 {
			return acp.InboxTakeResult{}, nil
		}
		text := e.inbox[0]
		e.inbox = e.inbox[1:]
		return acp.InboxTakeResult{Text: text, Count: 1, TakeID: "t"}, nil
	})
}

func (e *agyTest) request(method string, params, out any) error {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	return e.peer.Call(ctx, method, params, out)
}

func (e *agyTest) must(method string, params, out any) {
	e.t.Helper()
	if err := e.request(method, params, out); err != nil {
		e.t.Fatalf("%s: %v\n%s", method, err, e.dump())
	}
}

func (e *agyTest) prompt(roundID, text string) (acp.SessionPromptResult, error) {
	var res acp.SessionPromptResult
	err := e.request(acp.MethodSessionPrompt, acp.SessionPromptParams{SessionID: e.session, Prompt: []acp.ContentBlock{acp.TextBlock(text)},
		Meta: map[string]any{"roundId": roundID}}, &res)
	return res, err
}

func (e *agyTest) round(roundID, text string) {
	e.t.Helper()
	res, err := e.prompt(roundID, text)
	if err != nil || res.StopReason != "end_turn" {
		e.t.Fatalf("round %s: %+v %v\n%s", roundID, res, err, e.dump())
	}
}

// rollback takes the round back; the rounds that stay are named as the host does.
func (e *agyTest) rollback(roundID string, kept ...string) bool {
	e.t.Helper()
	var res acp.SessionRollbackResult
	if err := e.request(acp.MethodSessionRollback, acp.SessionRollbackParams{SessionID: e.session, RoundID: roundID, Inclusive: true,
		RemainingRounds: len(kept), DroppedTurns: 1, KeptRoundIDs: kept}, &res); err != nil {
		e.t.Fatalf("rollback %s: %v", roundID, err)
	}
	return res.Handled
}

func (e *agyTest) all(match func(map[string]any) bool) []map[string]any {
	e.mu.Lock()
	defer e.mu.Unlock()
	var out []map[string]any
	for _, u := range e.updates {
		if match(u) {
			out = append(out, u)
		}
	}
	return out
}

func (e *agyTest) wait(what string, match func(map[string]any) bool) map[string]any {
	e.t.Helper()
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if got := e.all(match); len(got) > 0 {
			return got[0]
		}
	}
	e.t.Fatalf("never came: %s\n%s", what, e.dump())
	return nil
}

func (e *agyTest) dump() string {
	var b strings.Builder
	for _, u := range e.all(func(u map[string]any) bool { return u["sessionUpdate"] != "available_commands_update" }) {
		raw, _ := json.Marshal(u)
		b.WriteString(clip(string(raw), 400) + "\n")
	}
	return b.String()
}

func clip(s string, n int) string {
	if len(s) > n {
		return s[:n] + "…"
	}
	return s
}

func meta(u map[string]any) map[string]any {
	m, _ := u["_meta"].(map[string]any)
	return m
}

func compactions(u map[string]any) bool {
	return u["sessionUpdate"] == "context_compaction" && u["status"] == "completed"
}

// reads writes n files of about 9k tokens and returns the steps that read them.
func (e *agyTest) reads(n int) []fakeReply {
	e.t.Helper()
	var steps []fakeReply
	for i := 1; i <= n; i++ {
		var b strings.Builder
		for l := range 780 {
			fmt.Fprintf(&b, "file %d line %d lorem ipsum dolor sit amet\n", i, l)
		}
		path := filepath.Join(e.work, fmt.Sprintf("part-%02d.txt", i))
		if err := os.WriteFile(path, []byte(b.String()), 0o600); err != nil {
			e.t.Fatal(err)
		}
		steps = append(steps, call("read_file", map[string]any{"Path": path}))
	}
	return steps
}

func newestSummary(req map[string]any) int {
	text, n := requestText(req), 0
	for i := 1; i < 20; i++ {
		if strings.Contains(text, fmt.Sprintf("%s%d:", summaryMark, i)) {
			n = i
		}
	}
	return n
}

func sameContext(t *testing.T, what string, want, got map[string]any) {
	t.Helper()
	w, g := requestTokens(want), requestTokens(got)
	t.Logf("%s: %d tokens before, %d after", what, w, g)
	if newestSummary(want) != newestSummary(got) || g > w*103/100 || g < w*97/100 {
		t.Fatalf("%s: summary %d and %d tokens, want summary %d and %d", what, newestSummary(got), g, newestSummary(want), w)
	}
}

// killAgy ends agy below the relay, as a crash would.
func (e *agyTest) killAgy() {
	e.t.Helper()
	below, err := proc.Descendants(e.relay.PID())
	if err != nil {
		e.t.Fatal(err)
	}
	name := "agy"
	if runtime.GOOS == "windows" {
		name = "agy.exe"
	}
	for _, p := range below {
		if strings.Contains(strings.ToLower(p.CommandLine), name) && strings.Contains(p.CommandLine, "--stdio") {
			if err := proc.KillProcessTree(p.PID); err != nil {
				e.t.Fatal(err)
			}
			return
		}
	}
	e.t.Fatalf("agy is not below the relay: %+v", below)
}
