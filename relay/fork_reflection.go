package relay

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"vantaloom.dev/sdk/go/acp"
)

// L75 danger reflection for Antigravity (every track: agy has no auto mode Vantaloom uses). agy 1.5.25 implements ACP
// `session/fork` (advertised as `sessionCapabilities.fork` in initialize): a new active session that carries the
// conversation so far, ready for a prompt. The relay — the one process between the host and agy — does the whole
// reflection on agy's own connection, and only when agy advertised the fork:
//
//  1. `session/fork` of the conversation (same working folder, same MCP servers: the same tools);
//  2. the fork goes into agy's read-only or ask-for-everything mode (never accept-edits), else no reflection;
//  3. `session/prompt` with the question (the 「裁决」 tool written at its end); the fork's updates are collected, not
//     forwarded; any permission it asks for is refused, its first tool call cancels the turn;
//  4. `session/close` when agy offers it; the fork's files (antigravity conversations/<id>.db*, brain/<id>/) are
//     deleted, the ones agy still holds when the relay exits.
//
// Nothing goes to Google's servers but what agy itself sends: the fork and the question are agy's own.

const (
	relayIDPrefix      = "vtl-relay-"
	forkReflectWait    = 90 * time.Second
	forkReplyCap       = 16 * 1024
	forkCleanupTimeout = 5 * time.Second
)

// agySessionInfo is what the relay keeps of a conversation agy runs: where, with which MCP servers, in which modes.
type agySessionInfo struct {
	cwd        string
	mcpServers json.RawMessage
	modes      []string
}

// forkCollector gathers one reflection fork's output.
type forkCollector struct {
	mu        sync.Mutex
	text      strings.Builder
	toolCalls []acp.DangerReflectionToolCall
	toolSeen  map[string]bool
	stop      chan struct{} // closed on the first tool call or when the reply reaches the cap
	stopped   bool
}

// reflectionState is the relay's part of the reflection.
type reflectionState struct {
	mu           sync.Mutex
	forkCap      bool
	closeCap     bool
	initIDs      map[string]bool               // host initialize request ids
	pendingNew   map[string]json.RawMessage    // host session/new | session/load request id -> params
	sessions     map[string]*agySessionInfo    // agy session id -> info
	permRequests map[string][2]string          // agy permission request id -> {session, toolCallId}
	waiting      map[string]map[string]bool    // session -> tool calls waiting for the host's permission answer
	injected     map[string]chan injectedReply // relay request id -> waiter
	forks        map[string]*forkCollector     // fork session id -> collector
	busy         map[string]bool               // sessions with a reflection running
	leftovers    []string                      // fork files agy still held
	cancels      map[string]context.CancelFunc // session -> its running reflection
	seq          atomic.Uint64
}

type injectedReply struct {
	result json.RawMessage
	err    *acp.RPCError
	at     uint64 // agy's answer: its line's number on agy's output (Relay.agyLines)
}

func (st *reflectionState) init() {
	st.initIDs = map[string]bool{}
	st.pendingNew = map[string]json.RawMessage{}
	st.sessions = map[string]*agySessionInfo{}
	st.permRequests = map[string][2]string{}
	st.waiting = map[string]map[string]bool{}
	st.injected = map[string]chan injectedReply{}
	st.forks = map[string]*forkCollector{}
	st.busy = map[string]bool{}
	st.cancels = map[string]context.CancelFunc{}
}

type rpcFrame struct {
	ID     json.RawMessage `json:"id"`
	Method string          `json:"method"`
	Params json.RawMessage `json:"params"`
	Result json.RawMessage `json:"result"`
	Error  *acp.RPCError   `json:"error"`
}

func idKey(raw json.RawMessage) string { return strings.TrimSpace(string(raw)) }

// noteHostLine remembers what the reflection needs from the host's side of the conversation: the initialize and
// session/new | session/load requests (their answers carry agy's capabilities and modes) and the host's answers to agy's
// permission requests (a call is reflected on only while it waits for one).
func (r *Relay) noteHostLine(line []byte) {
	if !bytes.Contains(line, []byte(`"initialize"`)) && !bytes.Contains(line, []byte(`"session/new"`)) &&
		!bytes.Contains(line, []byte(`"session/load"`)) && !bytes.Contains(line, []byte(`"outcome"`)) &&
		!bytes.Contains(line, []byte(`"session/cancel"`)) {
		return
	}
	var f rpcFrame
	if json.Unmarshal(bytes.TrimSpace(line), &f) != nil {
		return
	}
	st := &r.refl
	st.mu.Lock()
	defer st.mu.Unlock()
	if f.Method == acp.MethodSessionCancel {
		// The user stopped the conversation: a reflection running for it stops too (its fork is cancelled and deleted).
		if cancel := st.cancels[paramSessionID(f.Params)]; cancel != nil {
			cancel()
		}
		return
	}
	if len(f.ID) == 0 {
		return
	}
	switch f.Method {
	case acp.MethodInitialize:
		st.initIDs[idKey(f.ID)] = true
	case acp.MethodSessionNew, acp.MethodSessionLoad:
		st.pendingNew[idKey(f.ID)] = f.Params
	case "":
		if pr, ok := st.permRequests[idKey(f.ID)]; ok {
			delete(st.permRequests, idKey(f.ID))
			delete(st.waiting[pr[0]], pr[1])
		}
	}
}

// interceptAgyLine handles what agy writes that belongs to the reflection: answers to the relay's own requests, the
// fork's updates and requests (never forwarded); it notes agy's capabilities, sessions and permission requests on the
// way, and adds the reflection to agy's initialize answer when agy can fork. handled = do not forward; out = the line
// to forward instead (nil = unchanged).
func (r *Relay) interceptAgyLine(line []byte) (handled bool, out []byte) {
	st := &r.refl
	st.mu.Lock()
	quick := len(st.injected) > 0 || len(st.forks) > 0 || len(st.initIDs) > 0 || len(st.pendingNew) > 0
	st.mu.Unlock()
	if !quick && !bytes.Contains(line, []byte(acp.MethodSessionRequestPermission)) {
		return false, nil
	}
	var f rpcFrame
	if json.Unmarshal(bytes.TrimSpace(line), &f) != nil {
		return false, nil
	}
	key := idKey(f.ID)
	if f.Method == "" && key != "" {
		st.mu.Lock()
		ch, injected := st.injected[key]
		if injected {
			delete(st.injected, key)
		}
		isInit := st.initIDs[key]
		delete(st.initIDs, key)
		newParams, isNew := st.pendingNew[key]
		delete(st.pendingNew, key)
		st.mu.Unlock()
		switch {
		case injected:
			ch <- injectedReply{result: f.Result, err: f.Error, at: r.agyLines.Load()}
			return true, nil
		case isInit && f.Error == nil:
			return false, r.withReflectionCaps(line, f.Result)
		case isNew && f.Error == nil:
			r.noteSession(newParams, f.Result)
		}
		return false, nil
	}
	sessionID := paramSessionID(f.Params)
	st.mu.Lock()
	fc := st.forks[sessionID]
	if fc == nil && f.Method == acp.MethodSessionRequestPermission && key != "" {
		var p struct {
			ToolCall struct {
				ToolCallID string `json:"toolCallId"`
			} `json:"toolCall"`
		}
		_ = json.Unmarshal(f.Params, &p)
		if p.ToolCall.ToolCallID != "" {
			st.permRequests[key] = [2]string{sessionID, p.ToolCall.ToolCallID}
			if st.waiting[sessionID] == nil {
				st.waiting[sessionID] = map[string]bool{}
			}
			st.waiting[sessionID][p.ToolCall.ToolCallID] = true
		}
	}
	st.mu.Unlock()
	if fc == nil {
		return false, nil
	}
	switch {
	case f.Method == acp.MethodSessionUpdate:
		fc.note(f.Params)
	case key != "" && f.Method == acp.MethodSessionRequestPermission:
		// The fork may run nothing: refuse (and its first tool call has already cancelled the turn).
		r.answerAgy(f.ID, map[string]any{"outcome": map[string]any{"outcome": "cancelled"}}, nil)
	case key != "":
		r.answerAgy(f.ID, nil, &acp.RPCError{Code: acp.CodeInvalidRequest, Message: "not available in a Vantaloom reflection fork"})
	}
	return true, nil
}

func paramSessionID(raw json.RawMessage) string {
	var p struct {
		SessionID string `json:"sessionId"`
	}
	_ = json.Unmarshal(raw, &p)
	return strings.TrimSpace(p.SessionID)
}

// withReflectionCaps notes agy's fork / close capabilities and, when it can fork, advertises the reflection (with
// the 「裁决」 tool written into the question: the fork keeps the conversation's tool list).
func (r *Relay) withReflectionCaps(line []byte, result json.RawMessage) []byte {
	var res map[string]any
	dec := json.NewDecoder(bytes.NewReader(result))
	dec.UseNumber()
	if dec.Decode(&res) != nil {
		return nil
	}
	caps, _ := res["agentCapabilities"].(map[string]any)
	if caps == nil {
		return nil
	}
	sc, _ := caps["sessionCapabilities"].(map[string]any)
	_, canFork := sc["fork"]
	_, canClose := sc["close"]
	r.refl.mu.Lock()
	r.refl.forkCap, r.refl.closeCap = canFork, canClose
	r.refl.mu.Unlock()
	if !canFork {
		return nil
	}
	meta, _ := caps["_meta"].(map[string]any)
	caps["_meta"] = acp.DangerReflectionCaps(meta, true)
	if legacy, ok := res["capabilities"].(map[string]any); ok {
		lm, _ := legacy["_meta"].(map[string]any)
		legacy["_meta"] = acp.DangerReflectionCaps(lm, true)
	}
	var frame map[string]any
	dec = json.NewDecoder(bytes.NewReader(bytes.TrimSpace(line)))
	dec.UseNumber()
	if dec.Decode(&frame) != nil {
		return nil
	}
	frame["result"] = res
	raw, err := json.Marshal(frame)
	if err != nil {
		return nil
	}
	return append(raw, '\n')
}

// noteSession keeps a conversation's folder, MCP servers and agy's modes.
func (r *Relay) noteSession(params, result json.RawMessage) {
	var p struct {
		SessionID  string          `json:"sessionId"`
		Cwd        string          `json:"cwd"`
		McpServers json.RawMessage `json:"mcpServers"`
	}
	_ = json.Unmarshal(params, &p)
	var res struct {
		SessionID string `json:"sessionId"`
		Modes     struct {
			AvailableModes []struct {
				ID string `json:"id"`
			} `json:"availableModes"`
		} `json:"modes"`
	}
	_ = json.Unmarshal(result, &res)
	id := firstNonEmpty(res.SessionID, p.SessionID)
	if id == "" {
		return
	}
	info := &agySessionInfo{cwd: p.Cwd, mcpServers: p.McpServers}
	for _, m := range res.Modes.AvailableModes {
		if strings.TrimSpace(m.ID) != "" {
			info.modes = append(info.modes, strings.TrimSpace(m.ID))
		}
	}
	r.refl.mu.Lock()
	r.refl.sessions[id] = info
	r.refl.mu.Unlock()
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

// safeForkMode is the mode the fork runs in: agy's read-only plan mode, else its ask-for-everything mode. Never
// accept-edits or a bypass mode (an edit there would change files before anything could stop it).
func safeForkMode(modes []string) string {
	norm := func(s string) string {
		return strings.NewReplacer("-", "", "_", "", " ", "").Replace(strings.ToLower(strings.TrimSpace(s)))
	}
	for _, want := range []string{"plan", "readonly", "default", "ask"} {
		for _, m := range modes {
			if norm(m) == want {
				return m
			}
		}
	}
	return ""
}

func (fc *forkCollector) note(params json.RawMessage) {
	var p struct {
		Update struct {
			SessionUpdate string          `json:"sessionUpdate"`
			Content       json.RawMessage `json:"content"`
			ToolCallID    string          `json:"toolCallId"`
			Title         string          `json:"title"`
			Name          string          `json:"name"`
			RawInput      json.RawMessage `json:"rawInput"`
			Meta          map[string]any  `json:"_meta"`
		} `json:"update"`
	}
	if json.Unmarshal(params, &p) != nil {
		return
	}
	u := p.Update
	fc.mu.Lock()
	defer fc.mu.Unlock()
	switch u.SessionUpdate {
	case "agent_message_chunk":
		var c struct {
			Text string `json:"text"`
		}
		if json.Unmarshal(u.Content, &c) == nil {
			fc.text.WriteString(c.Text)
			if fc.text.Len() >= forkReplyCap {
				fc.stopLocked()
			}
		}
	case "tool_call", "tool_call_update":
		if u.ToolCallID == "" || fc.toolSeen[u.ToolCallID] {
			return
		}
		fc.toolSeen[u.ToolCallID] = true
		name, _ := u.Meta["toolName"].(string)
		name = firstNonEmpty(name, u.Name, u.Title)
		args := strings.TrimSpace(string(u.RawInput))
		if args == "" || args == "null" {
			args = "{}"
		}
		fc.toolCalls = append(fc.toolCalls, acp.DangerReflectionToolCall{Name: name, Arguments: args})
		fc.stopLocked()
	}
}

func (fc *forkCollector) stopLocked() {
	if !fc.stopped {
		fc.stopped = true
		close(fc.stop)
	}
}

// writeAgy sends one line to agy (the host's lines and the relay's own requests share agy's stdin).
func (r *Relay) writeAgy(line []byte) error {
	r.agyMu.Lock()
	defer r.agyMu.Unlock()
	if r.agyIn == nil {
		return errors.New("agy's input is not connected")
	}
	_, err := r.agyIn.Write(line)
	return err
}

func (r *Relay) answerAgy(id json.RawMessage, result any, rpcErr *acp.RPCError) {
	reply := map[string]any{"jsonrpc": "2.0", "id": id}
	if rpcErr != nil {
		reply["error"] = rpcErr
	} else {
		reply["result"] = result
	}
	raw, err := json.Marshal(reply)
	if err == nil {
		_ = r.writeAgy(append(raw, '\n'))
	}
}

func (r *Relay) notifyAgy(method string, params any) {
	raw, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "method": method, "params": params})
	if err == nil {
		_ = r.writeAgy(append(raw, '\n'))
	}
}

// callAgy sends the relay's own request to agy and waits for its answer.
func (r *Relay) callAgy(ctx context.Context, method string, params any, out any) error {
	rep, err := r.callAgyReply(ctx, method, params)
	if err != nil {
		return err
	}
	if out != nil && len(rep.result) > 0 {
		return json.Unmarshal(rep.result, out)
	}
	return nil
}

// callAgyReply is callAgy returning agy's whole answer (its result and where it came on agy's output).
func (r *Relay) callAgyReply(ctx context.Context, method string, params any) (injectedReply, error) {
	id := fmt.Sprintf("%s%d", relayIDPrefix, r.refl.seq.Add(1))
	ch := make(chan injectedReply, 1)
	forget := func() {
		r.refl.mu.Lock()
		delete(r.refl.injected, `"`+id+`"`)
		r.refl.mu.Unlock()
	}
	r.refl.mu.Lock()
	r.refl.injected[`"`+id+`"`] = ch
	r.refl.mu.Unlock()
	raw, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": id, "method": method, "params": params})
	if err != nil {
		forget()
		return injectedReply{}, err
	}
	if err := r.writeAgy(append(raw, '\n')); err != nil {
		forget()
		return injectedReply{}, err
	}
	select {
	case rep := <-ch:
		if rep.err != nil {
			return rep, fmt.Errorf("agy %s: %s", method, rep.err.Message)
		}
		return rep, nil
	case <-ctx.Done():
		forget()
		return injectedReply{}, ctx.Err()
	}
}

// reflect answers one `_vantaloom/danger_reflection/ask`.
func (r *Relay) reflect(ctx context.Context, p acp.DangerReflectionParams) acp.DangerReflectionResult {
	st := &r.refl
	st.mu.Lock()
	info := st.sessions[p.SessionID]
	canFork, canClose := st.forkCap, st.closeCap
	toolCallID := strings.TrimSpace(p.ToolCallID)
	ready := false
	if toolCallID == "" {
		ready = len(st.waiting[p.SessionID]) == 0
	} else {
		ready = st.waiting[p.SessionID][toolCallID]
	}
	busy := st.busy[p.SessionID]
	if info != nil && canFork && ready && !busy {
		st.busy[p.SessionID] = true
	}
	st.mu.Unlock()
	switch {
	case !canFork:
		return acp.DangerReflectionResult{Unsupported: "这个 agy 没有声明 session/fork"}
	case info == nil:
		return acp.DangerReflectionResult{Unsupported: "unknown session"}
	case !ready:
		return acp.DangerReflectionResult{Unsupported: "这条调用此刻没有在等待执行"}
	case busy:
		return acp.DangerReflectionResult{Error: "这个会话里已有一次反思在进行"}
	}
	defer func() {
		st.mu.Lock()
		delete(st.busy, p.SessionID)
		st.mu.Unlock()
	}()
	mode := safeForkMode(info.modes)
	if mode == "" {
		return acp.DangerReflectionResult{Unsupported: "agy 没有只读或逐项询问的模式，分叉里的编辑会直接生效"}
	}
	timeout := time.Duration(p.TimeoutMs) * time.Millisecond
	if timeout <= 0 {
		timeout = forkReflectWait
	}
	rctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	forkParams := map[string]any{"sessionId": p.SessionID, "cwd": info.cwd}
	if len(info.mcpServers) > 0 {
		forkParams["mcpServers"] = info.mcpServers
	} else {
		forkParams["mcpServers"] = []any{}
	}
	var forked struct {
		SessionID string `json:"sessionId"`
	}
	if err := r.callAgy(rctx, "session/fork", forkParams, &forked); err != nil || strings.TrimSpace(forked.SessionID) == "" {
		return failure(ctx, rctx, timeout, "fork the conversation in agy", err)
	}
	forkID := strings.TrimSpace(forked.SessionID)
	fc := &forkCollector{toolSeen: map[string]bool{}, stop: make(chan struct{})}
	st.mu.Lock()
	st.forks[forkID] = fc
	st.mu.Unlock()
	defer r.discardFork(forkID, canClose)

	if err := r.callAgy(rctx, acp.MethodSessionSetMode, map[string]any{"sessionId": forkID, "modeId": mode}, nil); err != nil {
		return failure(ctx, rctx, timeout, "switch the fork to "+mode, err)
	}
	type promptDone struct {
		res acp.SessionPromptResult
		err error
	}
	done := make(chan promptDone, 1)
	go func() {
		var res acp.SessionPromptResult
		err := r.callAgy(context.Background(), acp.MethodSessionPrompt, map[string]any{
			"sessionId": forkID, "prompt": []acp.ContentBlock{acp.TextBlock(p.Question)},
		}, &res)
		done <- promptDone{res, err}
	}()
	var pd promptDone
	select {
	case pd = <-done:
	case <-fc.stop:
		r.notifyAgy(acp.MethodSessionCancel, map[string]any{"sessionId": forkID})
		select {
		case pd = <-done:
		case <-time.After(forkCleanupTimeout):
		}
	case <-rctx.Done():
		r.notifyAgy(acp.MethodSessionCancel, map[string]any{"sessionId": forkID})
		return failure(ctx, rctx, timeout, "", rctx.Err())
	}
	fc.mu.Lock()
	out := acp.DangerReflectionResult{Text: fc.text.String(), ToolCalls: fc.toolCalls}
	fc.mu.Unlock()
	if pd.err != nil && out.Text == "" && len(out.ToolCalls) == 0 {
		out.Error = "agy: " + pd.err.Error()
	}
	if u := pd.res.Usage; u != nil {
		uu := *u
		out.Usage = &uu
	}
	return out
}

func failure(ctx, rctx context.Context, timeout time.Duration, what string, err error) acp.DangerReflectionResult {
	switch {
	case ctx.Err() != nil:
		return acp.DangerReflectionResult{Error: "运行被停止"}
	case errors.Is(rctx.Err(), context.DeadlineExceeded):
		return acp.DangerReflectionResult{Error: fmt.Sprintf("反思超时（%d 秒）", int(timeout.Seconds()))}
	case err == nil:
		return acp.DangerReflectionResult{Error: what + ": agy returned no session"}
	}
	return acp.DangerReflectionResult{Error: what + ": " + err.Error()}
}

// discardFork stops tracking the fork, closes it in agy when agy offers that, and deletes its files.
func (r *Relay) discardFork(forkID string, canClose bool) {
	if canClose {
		ctx, cancel := context.WithTimeout(context.Background(), forkCleanupTimeout)
		if err := r.callAgy(ctx, "session/close", map[string]any{"sessionId": forkID}, nil); err != nil {
			log.Printf("[acp-antigravity] close the reflection fork %s: %v", forkID, err)
		}
		cancel()
	}
	r.refl.mu.Lock()
	delete(r.refl.forks, forkID)
	r.refl.mu.Unlock()
	if left := removeForkFiles(r.roots, forkID); len(left) > 0 {
		r.refl.mu.Lock()
		r.refl.leftovers = append(r.refl.leftovers, left...)
		r.refl.mu.Unlock()
	}
}

// removeForkFiles deletes a fork's conversation files under each brain root's Antigravity folder — brain/<id>/ and
// conversations/<id>.db with its -wal / -shm — and returns the paths agy still holds open. Only entries named after the
// fork's own id (a UUID agy made) are touched.
func removeForkFiles(brainRoots []string, forkID string) []string {
	if len(strings.TrimSpace(forkID)) < 32 || strings.ContainsAny(forkID, `/\.`) {
		return nil
	}
	var left []string
	for _, root := range brainRoots {
		candidates := []string{filepath.Join(root, forkID)}
		convDir := filepath.Join(filepath.Dir(root), "conversations")
		if entries, err := os.ReadDir(convDir); err == nil {
			for _, e := range entries {
				if strings.HasPrefix(e.Name(), forkID) {
					candidates = append(candidates, filepath.Join(convDir, e.Name()))
				}
			}
		}
		for _, c := range candidates {
			if _, err := os.Lstat(c); err != nil {
				continue
			}
			if err := os.RemoveAll(c); err != nil {
				left = append(left, c)
			}
		}
	}
	return left
}

// removeLeftovers deletes the fork files agy held while it ran (called once agy has exited).
func (r *Relay) removeLeftovers() {
	r.refl.mu.Lock()
	left := r.refl.leftovers
	r.refl.leftovers = nil
	r.refl.mu.Unlock()
	for _, p := range left {
		if err := os.RemoveAll(p); err != nil {
			log.Printf("[acp-antigravity] delete the reflection fork file %s: %v", p, err)
		}
	}
}

// answerReflection serves the host's `_vantaloom/danger_reflection/ask` (in its own goroutine: it takes a while).
func (r *Relay) answerReflection(id json.RawMessage, params json.RawMessage) {
	var p acp.DangerReflectionParams
	reply := map[string]any{"jsonrpc": "2.0", "id": id}
	if err := json.Unmarshal(params, &p); err != nil {
		reply["error"] = &acp.RPCError{Code: acp.CodeInvalidParams, Message: err.Error()}
	} else {
		ctx, cancel := context.WithCancel(context.Background())
		r.refl.mu.Lock()
		r.refl.cancels[p.SessionID] = cancel
		r.refl.mu.Unlock()
		reply["result"] = r.reflect(ctx, p)
		r.refl.mu.Lock()
		delete(r.refl.cancels, p.SessionID)
		r.refl.mu.Unlock()
		cancel()
	}
	raw, err := json.Marshal(reply)
	if err == nil {
		r.write(append(raw, '\n'))
	}
}

// interceptReflectionAsk answers the host's reflection request itself (never forwarded to agy).
func (r *Relay) interceptReflectionAsk(line []byte) bool {
	if !bytes.Contains(line, []byte(acp.MethodVantaloomDangerReflection)) {
		return false
	}
	var f rpcFrame
	if json.Unmarshal(bytes.TrimSpace(line), &f) != nil || f.Method != acp.MethodVantaloomDangerReflection || len(f.ID) == 0 {
		return false
	}
	go r.answerReflection(f.ID, f.Params)
	return true
}
