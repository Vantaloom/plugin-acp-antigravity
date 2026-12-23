package relay

import (
	"bytes"
	"context"
	"encoding/json"
	"time"

	"vantaloom.dev/plugins/acp-antigravity/transcript"
	"vantaloom.dev/sdk/go/acp"
)

// nameMCPCall makes a call_mcp_tool call the call of the tool it runs, as earlier agy versions showed it: the host
// knows Vantaloom's tools (their cards, and that they are approved by Vantaloom itself) by that name.
func nameMCPCall(call map[string]any) {
	if name, _ := call["name"].(string); name != transcript.MCPCallTool {
		return
	}
	for _, field := range []string{"rawInput", "args"} {
		input, _ := call[field].(map[string]any)
		name, args, ok := transcript.MCPCall(input)
		if !ok {
			continue
		}
		call["name"], call["title"] = name, "Run "+name
		call[field] = args
	}
}

// nameAskedCall does the same in agy's permission request.
func nameAskedCall(line []byte) []byte {
	if !bytes.Contains(line, []byte(acp.MethodSessionRequestPermission)) || !bytes.Contains(line, []byte(`"`+transcript.MCPCallTool+`"`)) {
		return line
	}
	msg, ok := decodeMessage(line)
	if !ok || msg["method"] != acp.MethodSessionRequestPermission {
		return line
	}
	params, _ := msg["params"].(map[string]any)
	call, _ := params["toolCall"].(map[string]any)
	if call == nil {
		return line
	}
	nameMCPCall(call)
	nameTool(call)
	return encodeMessage(msg, line)
}

// nameTool copies the tool's name to where the host looks for it.
func nameTool(call map[string]any) {
	name, _ := call["name"].(string)
	if name == "" {
		return
	}
	meta, _ := call["_meta"].(map[string]any)
	if meta == nil {
		meta = map[string]any{}
	}
	if _, has := meta["toolName"]; !has {
		meta["toolName"] = name
		call["_meta"] = meta
	}
}

func decodeMessage(line []byte) (map[string]any, bool) {
	var msg map[string]any
	dec := json.NewDecoder(bytes.NewReader(bytes.TrimSpace(line)))
	dec.UseNumber()
	return msg, dec.Decode(&msg) == nil
}

// encodeMessage is the line for a changed message, the original when it cannot be written.
func encodeMessage(msg map[string]any, line []byte) []byte {
	out, err := json.Marshal(msg)
	if err != nil {
		return line
	}
	return append(out, '\n')
}

// noteCall follows which tool calls of a session are under way.
func (st *reflectionState) noteCall(sessionID, toolCallID string, ended bool) {
	if sessionID == "" || toolCallID == "" {
		return
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	if ended {
		delete(st.open[sessionID], toolCallID)
		return
	}
	if st.open[sessionID] == nil {
		st.open[sessionID] = map[string]bool{}
	}
	st.open[sessionID][toolCallID] = true
}

// endCalls: the turn is over, and so is every call of it.
func (st *reflectionState) endCalls(sessionID string) {
	st.mu.Lock()
	defer st.mu.Unlock()
	delete(st.open, sessionID)
	delete(st.waiting, sessionID)
	for key, asked := range st.permRequests {
		if asked[0] == sessionID {
			delete(st.permRequests, key)
		}
	}
}

// awaitCall reports whether the call can be reflected on: it waits for its approval, or agy waits for its result, as
// for a tool of Vantaloom's that asks before it runs ("": no call, nothing waits). agy sends a call to Vantaloom's MCP
// server and its report of it to us at the same moment, and a sub-agent's call is read from its transcript, so the
// report may still be on its way.
func (r *Relay) awaitCall(ctx context.Context, sessionID, toolCallID string) bool {
	const reportDelay = 2 * time.Second
	st := &r.refl
	for deadline := time.Now().Add(reportDelay); ; {
		st.mu.Lock()
		waiting := len(st.waiting[sessionID])
		open := st.waiting[sessionID][toolCallID] || st.open[sessionID][toolCallID]
		st.mu.Unlock()
		if toolCallID == "" {
			return waiting == 0
		}
		if open || time.Now().After(deadline) || ctx.Err() != nil {
			return open
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func notOpenReason(toolCallID string) string {
	if toolCallID == "" {
		return "agy 此刻还有调用在等审批，不能做轮末反思"
	}
	return "agy 这一轮里没有这条还没做完的调用（" + toolCallID + "）"
}
