package relay

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"vantaloom.dev/plugins/acp-antigravity/transcript"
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
	resumeCap    bool
	initIDs      map[string]bool               // host initialize request ids
	pendingNew   map[string]json.RawMessage    // host session/new | session/load request id -> params
	permRequests map[string][2]string          // agy permission request id -> {session, toolCallId}
	waiting      map[string]map[string]bool    // session -> tool calls waiting for the host's permission answer
	open         map[string]map[string]bool    // session -> tool calls that have started and not ended
	injected     map[string]injectedCall       // relay request id -> waiter
	forks        map[string]*forkCollector     // fork session id -> collector
	busy         map[string]bool               // sessions with a reflection running
	leftovers    []string                      // fork files agy still held
	cancels      map[string]context.CancelFunc // session -> its running reflection
	seq          atomic.Uint64
}

type injectedCall struct {
	ch   chan injectedReply
	then func(injectedReply) // run before agy's next line is read
}

type injectedReply struct {
	result json.RawMessage
	err    *acp.RPCError
	at     uint64 // agy's answer: its line's number on agy's output (Relay.agyLines)
}

func (st *reflectionState) init() {
	st.initIDs = map[string]bool{}
	st.pendingNew = map[string]json.RawMessage{}
	st.open = map[string]map[string]bool{}
	st.permRequests = map[string][2]string{}
	st.waiting = map[string]map[string]bool{}
	st.injected = map[string]injectedCall{}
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
		call, injected := st.injected[key]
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
			rep := injectedReply{result: f.Result, err: f.Error, at: r.agyLines.Load()}
			if call.then != nil && f.Error == nil {
				call.then(rep)
			}
			call.ch <- rep
			return true, nil
		case isInit && f.Error == nil:
			return false, r.withRelayCaps(line, f.Result)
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

// withRelayCaps notes agy's session capabilities and, when it can fork, advertises what the relay does with forks: the
// rollback (rollback.go) and the reflection (with the 「裁决」 tool written into the question: the fork keeps the
// conversation's tool list).
func (r *Relay) withRelayCaps(line []byte, result json.RawMessage) []byte {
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
	_, canResume := sc["resume"]
	r.refl.mu.Lock()
	r.refl.forkCap, r.refl.closeCap, r.refl.resumeCap = canFork, canClose, canResume
	r.refl.mu.Unlock()
	if !canFork {
		return nil
	}
	sc["rollback"] = map[string]any{}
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
		if name == transcript.MCPCallTool {
			var input map[string]any
			_ = json.Unmarshal(u.RawInput, &input)
			if tool, toolArgs, ok := transcript.MCPCall(input); ok {
				name = tool
				u.RawInput, _ = json.Marshal(toolArgs)
			}
		}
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
