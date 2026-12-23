package relay

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"vantaloom.dev/sdk/go/acp"
)

const (
	mainConv = "11111111-2222-4333-8444-555555555555"
	forkConv = "99999999-8888-4777-8666-555555555555"
)

// reflHarness: host <-> relay <-> fake agy, over pipes, with a brain root in a temp folder.
type reflHarness struct {
	t        *testing.T
	relay    *Relay
	root     string // .../antigravity/brain
	hostIn   *io.PipeWriter
	hostOut  *bufio.Scanner
	agyIn    *bufio.Scanner
	agyOut   *io.PipeWriter
	agyMu    sync.Mutex
	hostSeen chan map[string]any
}

func newReflHarness(t *testing.T) *reflHarness {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	root := filepath.Join(t.TempDir(), "antigravity", "brain")
	for _, d := range []string{filepath.Join(root, mainConv), filepath.Join(filepath.Dir(root), "conversations")} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	_ = os.WriteFile(filepath.Join(filepath.Dir(root), "conversations", mainConv+".db"), []byte("main"), 0o600)
	hostInR, hostInW := io.Pipe()
	hostOutR, hostOutW := io.Pipe()
	agyInR, agyInW := io.Pipe()
	agyOutR, agyOutW := io.Pipe()
	t.Cleanup(func() { _ = hostInW.Close(); _ = hostOutW.Close(); _ = agyInW.Close(); _ = agyOutW.Close() })
	r := New(hostOutW, []string{root})
	go r.PumpHost(hostInR, agyInW)
	go r.Pump(ctx, agyOutR)
	h := &reflHarness{t: t, relay: r, root: root, hostIn: hostInW, agyOut: agyOutW, hostSeen: make(chan map[string]any, 64)}
	h.hostOut = bufio.NewScanner(hostOutR)
	h.hostOut.Buffer(make([]byte, 1<<20), 1<<24)
	h.agyIn = bufio.NewScanner(agyInR)
	h.agyIn.Buffer(make([]byte, 1<<20), 1<<24)
	go func() {
		for h.hostOut.Scan() {
			var m map[string]any
			_ = json.Unmarshal(h.hostOut.Bytes(), &m)
			h.hostSeen <- m
		}
	}()
	return h
}

func (h *reflHarness) send(w io.Writer, v any) {
	raw, _ := json.Marshal(v)
	h.agyMu.Lock()
	defer h.agyMu.Unlock()
	_, _ = w.Write(append(raw, '\n'))
}

func (h *reflHarness) fromHost(v any) { h.send(h.hostIn, v) }
func (h *reflHarness) fromAgy(v any)  { h.send(h.agyOut, v) }

// agyReads returns the next line agy receives.
func (h *reflHarness) agyReads() map[string]any {
	h.t.Helper()
	if !h.agyIn.Scan() {
		h.t.Fatal("agy's input closed")
	}
	var m map[string]any
	_ = json.Unmarshal(h.agyIn.Bytes(), &m)
	return m
}

// hostReads returns the next line the host receives (fails after a while).
func (h *reflHarness) hostReads() map[string]any {
	h.t.Helper()
	select {
	case m := <-h.hostSeen:
		return m
	case <-time.After(10 * time.Second):
		h.t.Fatal("the host got nothing")
		return nil
	}
}

// setup: initialize (agy advertises fork + close when canFork), session/new with agy's modes, and a permission
// request for call_1 that waits for the host.
func (h *reflHarness) setup(canFork bool, modes []string) map[string]any {
	h.fromHost(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]any{"protocolVersion": 1}})
	h.agyReads()
	sc := map[string]any{"close": map[string]any{}}
	if canFork {
		sc["fork"] = map[string]any{}
	}
	h.fromAgy(map[string]any{"jsonrpc": "2.0", "id": 1, "result": map[string]any{"protocolVersion": 1, "agentCapabilities": map[string]any{"sessionCapabilities": sc}}})
	initRes := h.hostReads()
	h.fromHost(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": map[string]any{
		"cwd": "D:/work", "mcpServers": []any{map[string]any{"type": "http", "name": "vantaloom", "url": "http://127.0.0.1:9/mcp"}}}})
	h.agyReads()
	var avail []any
	for _, m := range modes {
		avail = append(avail, map[string]any{"id": m, "name": m})
	}
	h.fromAgy(map[string]any{"jsonrpc": "2.0", "id": 2, "result": map[string]any{"sessionId": mainConv, "modes": map[string]any{"availableModes": avail, "currentModeId": "accept-edits"}}})
	h.hostReads()
	h.fromAgy(map[string]any{"jsonrpc": "2.0", "id": "perm-1", "method": "session/request_permission", "params": map[string]any{
		"sessionId": mainConv, "toolCall": map[string]any{"toolCallId": "call_1", "title": "rm -rf build"}}})
	if got := h.hostReads(); got["method"] != "session/request_permission" {
		h.t.Fatalf("the main session's permission request must reach the host: %v", got)
	}
	return initRes
}

func (h *reflHarness) ask(timeoutMs int) {
	h.fromHost(map[string]any{"jsonrpc": "2.0", "id": 3, "method": acp.MethodVantaloomDangerReflection, "params": acp.DangerReflectionParams{
		SessionID: mainConv, ToolCallID: "call_1", Question: "危险反思暂停：…「裁决」工具", TimeoutMs: timeoutMs}})
}

// reflection result for request 3 (anything else reaching the host meanwhile fails the test).
func (h *reflHarness) reflection() acp.DangerReflectionResult {
	h.t.Helper()
	m := h.hostReads()
	if id, _ := m["id"].(float64); id != 3 {
		h.t.Fatalf("the host got a fork's line: %v", m)
	}
	raw, _ := json.Marshal(m["result"])
	var res acp.DangerReflectionResult
	_ = json.Unmarshal(raw, &res)
	return res
}

func (h *reflHarness) writeForkFiles() {
	_ = os.MkdirAll(filepath.Join(h.root, forkConv, ".system_generated"), 0o700)
	conv := filepath.Join(filepath.Dir(h.root), "conversations")
	for _, ext := range []string{".db", ".db-wal", ".db-shm"} {
		_ = os.WriteFile(filepath.Join(conv, forkConv+ext), []byte("fork"), 0o600)
	}
}

func (h *reflHarness) assertForkGone() {
	h.t.Helper()
	conv := filepath.Join(filepath.Dir(h.root), "conversations")
	entries, _ := os.ReadDir(conv)
	if len(entries) != 1 || entries[0].Name() != mainConv+".db" {
		h.t.Fatalf("conversations after the reflection: %v", entries)
	}
	if raw, _ := os.ReadFile(filepath.Join(conv, mainConv+".db")); string(raw) != "main" {
		h.t.Fatal("the main conversation changed")
	}
	if _, err := os.Stat(filepath.Join(h.root, forkConv)); !os.IsNotExist(err) {
		h.t.Fatalf("the fork's brain folder is still there: %v", err)
	}
}

// expectAgy reads agy's next line and checks its method (answering it is the caller's business).
func (h *reflHarness) expectAgy(method string) map[string]any {
	h.t.Helper()
	m := h.agyReads()
	if m["method"] != method {
		h.t.Fatalf("agy got %v, want %s", m, method)
	}
	return m
}

func TestAgyReflectionForksAsksAndDeletesTheFork(t *testing.T) {
	h := newReflHarness(t)
	initRes := h.setup(true, []string{"default", "accept-edits"})
	raw, _ := json.Marshal(initRes["result"])
	var init acp.InitializeResult
	_ = json.Unmarshal(raw, &init)
	if !acp.AgentSupportsDangerReflection(init.AgentCapabilities) || !acp.AgentWantsVerdictToolQuestion(init.AgentCapabilities) {
		t.Fatalf("initialize must advertise the reflection when agy can fork: %s", raw)
	}
	h.ask(10000)
	fork := h.expectAgy("session/fork")
	fp, _ := fork["params"].(map[string]any)
	if fp["sessionId"] != mainConv || fp["cwd"] != "D:/work" || len(fp["mcpServers"].([]any)) != 1 {
		t.Fatalf("fork params: %v", fp)
	}
	h.writeForkFiles()
	h.fromAgy(map[string]any{"jsonrpc": "2.0", "id": fork["id"], "result": map[string]any{"sessionId": forkConv}})
	mode := h.expectAgy("session/set_mode")
	if mp, _ := mode["params"].(map[string]any); mp["sessionId"] != forkConv || mp["modeId"] != "default" {
		t.Fatalf("fork mode: %v", mode)
	}
	h.fromAgy(map[string]any{"jsonrpc": "2.0", "id": mode["id"], "result": map[string]any{}})
	prompt := h.expectAgy("session/prompt")
	pp, _ := prompt["params"].(map[string]any)
	if pp["sessionId"] != forkConv || !strings.Contains(mustJSON(pp["prompt"]), "危险反思暂停") {
		t.Fatalf("prompt: %v", pp)
	}
	text := `<DangerDecision>{"action":"cancel","reason":"会删到工作区外"}</DangerDecision>`
	h.fromAgy(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{"sessionId": forkConv,
		"update": map[string]any{"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": text}}}})
	h.fromAgy(map[string]any{"jsonrpc": "2.0", "id": "fork-perm", "method": "session/request_permission", "params": map[string]any{
		"sessionId": forkConv, "toolCall": map[string]any{"toolCallId": "f1"}}})
	if ans := h.agyReads(); ans["id"] != "fork-perm" || !strings.Contains(mustJSON(ans["result"]), `"cancelled"`) {
		t.Fatalf("the fork's permission must be refused by the relay: %v", ans)
	}
	h.fromAgy(map[string]any{"jsonrpc": "2.0", "id": prompt["id"], "result": map[string]any{"stopReason": "end_turn",
		"usage": map[string]any{"inputTokens": 20, "outputTokens": 9, "cachedReadTokens": 4000}}})
	closeReq := h.expectAgy("session/close")
	h.fromAgy(map[string]any{"jsonrpc": "2.0", "id": closeReq["id"], "result": map[string]any{}})
	res := h.reflection()
	if res.Text != text || res.Error != "" || res.Usage == nil || res.Usage.CachedReadTokens != 4000 {
		t.Fatalf("result: %+v", res)
	}
	h.assertForkGone()
}

// The fork's first tool call cancels its turn; the call comes back as what the model did (a format error for the
// parser unless it is the 「裁决」 tool).
func TestAgyReflectionCancelsOnTheForksToolCall(t *testing.T) {
	h := newReflHarness(t)
	h.setup(true, []string{"plan", "default"})
	h.ask(10000)
	fork := h.expectAgy("session/fork")
	h.fromAgy(map[string]any{"jsonrpc": "2.0", "id": fork["id"], "result": map[string]any{"sessionId": forkConv}})
	mode := h.expectAgy("session/set_mode")
	if mp, _ := mode["params"].(map[string]any); mp["modeId"] != "plan" {
		t.Fatalf("plan mode is preferred: %v", mode)
	}
	h.fromAgy(map[string]any{"jsonrpc": "2.0", "id": mode["id"], "result": map[string]any{}})
	prompt := h.expectAgy("session/prompt")
	h.fromAgy(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{"sessionId": forkConv,
		"update": map[string]any{"sessionUpdate": "tool_call", "toolCallId": "t9", "name": "run_command", "rawInput": map[string]any{"CommandLine": "ls"}}}})
	if c := h.expectAgy("session/cancel"); mustJSON(c["params"]) != `{"sessionId":"`+forkConv+`"}` {
		t.Fatalf("cancel: %v", c)
	}
	h.fromAgy(map[string]any{"jsonrpc": "2.0", "id": prompt["id"], "result": map[string]any{"stopReason": "cancelled"}})
	closeReq := h.expectAgy("session/close")
	h.fromAgy(map[string]any{"jsonrpc": "2.0", "id": closeReq["id"], "result": map[string]any{}})
	res := h.reflection()
	if len(res.ToolCalls) != 1 || res.ToolCalls[0].Name != "run_command" || res.ToolCalls[0].Arguments != `{"CommandLine":"ls"}` {
		t.Fatalf("result: %+v", res)
	}
}

// The user's stop (the host's session/cancel of the conversation) ends the reflection and still deletes the fork.
func TestAgyReflectionStopsWithTheConversation(t *testing.T) {
	h := newReflHarness(t)
	h.setup(true, []string{"default"})
	h.ask(30000)
	fork := h.expectAgy("session/fork")
	h.writeForkFiles()
	h.fromAgy(map[string]any{"jsonrpc": "2.0", "id": fork["id"], "result": map[string]any{"sessionId": forkConv}})
	mode := h.expectAgy("session/set_mode")
	h.fromAgy(map[string]any{"jsonrpc": "2.0", "id": mode["id"], "result": map[string]any{}})
	h.expectAgy("session/prompt")
	h.fromHost(map[string]any{"jsonrpc": "2.0", "method": "session/cancel", "params": map[string]any{"sessionId": mainConv}})
	// The host's own cancel goes on to agy, and the fork is cancelled too (in either order).
	cancelled := map[string]bool{}
	for range 2 {
		c := h.expectAgy("session/cancel")
		p, _ := c["params"].(map[string]any)
		cancelled[p["sessionId"].(string)] = true
	}
	if !cancelled[mainConv] || !cancelled[forkConv] {
		t.Fatalf("cancels: %v", cancelled)
	}
	closeReq := h.expectAgy("session/close")
	h.fromAgy(map[string]any{"jsonrpc": "2.0", "id": closeReq["id"], "result": map[string]any{}})
	if res := h.reflection(); res.Error != "运行被停止" {
		t.Fatalf("result: %+v", res)
	}
	h.assertForkGone()
}

// No fork in agy, or no mode where edits ask: no reflection (the guardrail window takes over); agy is not touched.
func TestAgyReflectionNeedsForkAndASafeMode(t *testing.T) {
	h := newReflHarness(t)
	initRes := h.setup(false, []string{"default"})
	if strings.Contains(mustJSON(initRes), acp.AgentMetaDangerReflection) {
		t.Fatalf("no fork, no reflection advertised: %v", initRes)
	}
	h.ask(5000)
	if res := h.reflection(); res.Unsupported == "" {
		t.Fatalf("without fork: %+v", res)
	}
	h2 := newReflHarness(t)
	h2.setup(true, []string{"accept-edits", "bypass-permissions"})
	h2.ask(5000)
	if res := h2.reflection(); !strings.Contains(res.Unsupported, "只读或逐项询问") {
		t.Fatalf("without a safe mode: %+v", res)
	}
	if safeForkMode([]string{"Accept Edits", "Ask"}) != "Ask" || safeForkMode(nil) != "" {
		t.Fatal("safeForkMode")
	}
	if left := removeForkFiles([]string{h2.root}, "short"); left != nil {
		t.Fatal("a short id is never cleaned")
	}
}
