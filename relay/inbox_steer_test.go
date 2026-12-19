package relay

import (
	"strings"
	"testing"
	"time"

	"vantaloom.dev/sdk/go/acp"
)

// inboxSetup: initialize (the host advertises the inbox when withInbox), session/new, and the host's prompt (id 5).
func (h *reflHarness) inboxSetup(withInbox bool) {
	h.t.Helper()
	caps := map[string]any{"terminal": true}
	if withInbox {
		caps["_meta"] = map[string]any{acp.ClientMetaInbox: true}
	}
	h.fromHost(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]any{"protocolVersion": 1, "clientCapabilities": caps}})
	h.agyReads()
	h.fromAgy(map[string]any{"jsonrpc": "2.0", "id": 1, "result": map[string]any{"protocolVersion": 1, "agentCapabilities": map[string]any{}}})
	h.hostReads()
	h.fromHost(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": map[string]any{"cwd": "D:/work", "mcpServers": []any{}}})
	h.agyReads()
	h.fromAgy(map[string]any{"jsonrpc": "2.0", "id": 2, "result": map[string]any{"sessionId": mainConv}})
	h.hostReads()
	h.fromHost(map[string]any{"jsonrpc": "2.0", "id": 5, "method": "session/prompt", "params": map[string]any{
		"sessionId": mainConv, "prompt": []any{map[string]any{"type": "text", "text": "a long task"}}}})
	h.expectAgy("session/prompt")
}

// toolDone: agy reports a call of the session finished.
func (h *reflHarness) toolDone(sessionID, callID string) {
	h.fromAgy(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{"sessionId": sessionID,
		"update": map[string]any{"sessionUpdate": "tool_call_update", "toolCallId": callID, "name": "run_command", "status": "completed"}}})
}

// expectToolDone: the host gets the call's end (before anything the relay asks about it).
func (h *reflHarness) expectToolDone(callID string) {
	h.t.Helper()
	m := h.hostReads()
	if u := updateOf(m); u["toolCallId"] != callID || u["status"] != "completed" {
		h.t.Fatalf("want the end of %s, the host got %v", callID, m)
	}
}

// expectTake: the relay's `_vantaloom/inbox/take` at this moment.
func (h *reflHarness) expectTake(moment string) map[string]any {
	h.t.Helper()
	m := h.hostReads()
	p, _ := m["params"].(map[string]any)
	if m["method"] != acp.MethodVantaloomInboxTake || p["moment"] != moment || p["sessionId"] != mainConv {
		h.t.Fatalf("want an inbox take (%s), the host got %v", moment, m)
	}
	return m
}

// answerHost / answerAgy reply to a request the relay sent to the host / to agy.
func (h *reflHarness) answerHost(req map[string]any, result any) {
	h.fromHost(map[string]any{"jsonrpc": "2.0", "id": req["id"], "result": result})
}

func (h *reflHarness) answerAgy(req map[string]any, result any) {
	h.fromAgy(map[string]any{"jsonrpc": "2.0", "id": req["id"], "result": result})
}

// expectReply: the host gets agy's answer to its prompt 5.
func (h *reflHarness) expectReply() map[string]any {
	h.t.Helper()
	m := h.hostReads()
	if id, _ := m["id"].(float64); id != 5 || m["method"] != nil {
		h.t.Fatalf("want the answer to the host's prompt, the host got %v", m)
	}
	res, _ := m["result"].(map[string]any)
	return res
}

func (h *reflHarness) hostQuiet(d time.Duration) {
	h.t.Helper()
	select {
	case m := <-h.hostSeen:
		h.t.Fatalf("the host should get nothing now, got %v", m)
	case <-time.After(d):
	}
}

func (h *reflHarness) agyChunk(text string) {
	h.fromAgy(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{"sessionId": mainConv,
		"update": map[string]any{"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": text}}}})
}

// After a tool call ends, the relay takes the inbox (moment step) and steers what came into agy's running turn as a
// second session/prompt. agy answering the steer at once leaves the host's prompt in charge; its end is taken (moment
// end) and, with nothing more, agy's own answer goes to the host unchanged.
func TestInboxSteersAfterAToolCallEnds(t *testing.T) {
	h := newReflHarness(t)
	h.inboxSetup(true)
	h.toolDone(mainConv, "call_1")
	h.expectToolDone("call_1")
	take := h.expectTake("step")
	interjection := "<system-reminder>\nThe user sent this while you were working (user interjection).\n\n<message>\nalso update the README\n</message>\n</system-reminder>"
	h.answerHost(take, map[string]any{"text": interjection, "count": 1, "takeId": "take-1"})
	steer := h.expectAgy("session/prompt")
	sp, _ := steer["params"].(map[string]any)
	if sp["sessionId"] != mainConv || !strings.Contains(mustJSON(sp["prompt"]), "also update the README") ||
		!strings.HasPrefix(steer["id"].(string), relayIDPrefix) {
		t.Fatalf("steer: %v", steer)
	}
	h.answerAgy(steer, map[string]any{"stopReason": "end_turn"})
	h.agyChunk("README updated too")
	if u := updateOf(h.hostReads()); u["sessionUpdate"] != "agent_message_chunk" {
		t.Fatalf("the steer's answer must stay with the relay; the host got %v", u)
	}
	h.fromAgy(map[string]any{"jsonrpc": "2.0", "id": 5, "result": map[string]any{"stopReason": "end_turn", "usage": map[string]any{"inputTokens": 1200}}})
	end := h.expectTake("end")
	h.answerHost(end, map[string]any{})
	res := h.expectReply()
	if res["stopReason"] != "end_turn" || mustJSON(res["usage"]) != `{"inputTokens":1200}` {
		t.Fatalf("reply: %v", res)
	}
}

// agy may hand the rest of the turn to the steering prompt and answer the host's prompt right away: the host's turn
// still runs (its answer waits), the steps after it still take the inbox, and the answer goes out when the steer ends,
// with the steer's outcome.
func TestInboxHoldsTheHostsAnswerWhileASteerCarriesTheTurn(t *testing.T) {
	h := newReflHarness(t)
	h.inboxSetup(true)
	h.toolDone(mainConv, "call_1")
	h.expectToolDone("call_1")
	h.answerHost(h.expectTake("step"), map[string]any{"text": "mail from another session", "count": 1, "takeId": "take-1"})
	steer := h.expectAgy("session/prompt")
	h.fromAgy(map[string]any{"jsonrpc": "2.0", "id": 5, "result": map[string]any{"stopReason": "end_turn", "usage": map[string]any{"inputTokens": 10}}})
	h.toolDone(mainConv, "call_2")
	h.expectToolDone("call_2") // not the answer to prompt 5: the turn goes on
	h.answerHost(h.expectTake("step"), map[string]any{})
	h.answerAgy(steer, map[string]any{"stopReason": "end_turn", "usage": map[string]any{"inputTokens": 99}})
	h.answerHost(h.expectTake("end"), map[string]any{})
	res := h.expectReply()
	if res["stopReason"] != "end_turn" || mustJSON(res["usage"]) != `{"inputTokens":99}` {
		t.Fatalf("the host's answer carries the steer's outcome: %v", res)
	}
}

// Nothing is taken while agy waits on the user (it refuses a steer then); a steer agy refuses anyway goes back to the
// host (`_vantaloom/inbox/return`), so the items return unread and follow with the next turn.
func TestInboxReturnsWhatAgyDidNotTake(t *testing.T) {
	h := newReflHarness(t)
	h.inboxSetup(true)
	h.fromAgy(map[string]any{"jsonrpc": "2.0", "id": "perm-9", "method": "session/request_permission", "params": map[string]any{
		"sessionId": mainConv, "toolCall": map[string]any{"toolCallId": "call_2", "title": "rm -rf build"}}})
	if m := h.hostReads(); m["method"] != "session/request_permission" {
		t.Fatalf("permission: %v", m)
	}
	h.toolDone(mainConv, "call_1") // a parallel call ends while call_2 waits for the user
	h.expectToolDone("call_1")
	h.hostQuiet(300 * time.Millisecond)

	h.fromHost(map[string]any{"jsonrpc": "2.0", "id": "perm-9", "result": map[string]any{"outcome": map[string]any{"outcome": "selected", "optionId": "allow"}}})
	if m := h.agyReads(); m["id"] != "perm-9" {
		t.Fatalf("the answer goes on to agy: %v", m)
	}
	h.toolDone(mainConv, "call_3")
	h.expectToolDone("call_3")
	h.answerHost(h.expectTake("step"), map[string]any{"text": "stop after the build", "count": 1, "takeId": "take-7"})
	steer := h.expectAgy("session/prompt")
	h.fromAgy(map[string]any{"jsonrpc": "2.0", "id": steer["id"], "error": map[string]any{"code": -32603,
		"message": "the running prompt is waiting for a permission or question answer; answer it or send session/cancel, then send this prompt again"}})
	ret := h.hostReads()
	rp, _ := ret["params"].(map[string]any)
	if ret["method"] != acp.MethodVantaloomInboxReturn || rp["takeId"] != "take-7" || !strings.Contains(mustJSON(rp["reason"]), "waiting for a permission") {
		t.Fatalf("return: %v", ret)
	}
	h.answerHost(ret, map[string]any{})
	h.fromAgy(map[string]any{"jsonrpc": "2.0", "id": 5, "result": map[string]any{"stopReason": "end_turn"}})
	h.answerHost(h.expectTake("end"), map[string]any{})
	h.expectReply()
}

// When agy would end the turn, what arrived meanwhile keeps the same host turn going: the answer waits, agy gets the
// items as a prompt, and only an end with nothing new reaches the host.
func TestInboxEndTakeKeepsTheTurnGoing(t *testing.T) {
	h := newReflHarness(t)
	h.inboxSetup(true)
	h.fromAgy(map[string]any{"jsonrpc": "2.0", "id": 5, "result": map[string]any{"stopReason": "end_turn"}})
	h.answerHost(h.expectTake("end"), map[string]any{"text": "<system-reminder>\nplugin notice: build finished\n</system-reminder>", "count": 1, "takeId": "take-2"})
	steer := h.expectAgy("session/prompt")
	if !strings.Contains(mustJSON(steer["params"]), "build finished") {
		t.Fatalf("steer: %v", steer)
	}
	h.agyChunk("the build finished, moving on")
	if u := updateOf(h.hostReads()); u["sessionUpdate"] != "agent_message_chunk" {
		t.Fatalf("the continuation belongs to the host's turn: %v", u)
	}
	h.answerAgy(steer, map[string]any{"stopReason": "end_turn"})
	h.answerHost(h.expectTake("end"), map[string]any{})
	if res := h.expectReply(); res["stopReason"] != "end_turn" {
		t.Fatalf("reply: %v", res)
	}
}

// No take without the host's inbox extension, for a sub-agent's call shown on its caller, for a session the host did
// not prompt (a danger-reflection fork is prompted by the relay), nor after the user stopped the turn.
func TestInboxTakesOnlyForTheHostsRunningPrompt(t *testing.T) {
	h := newReflHarness(t)
	h.inboxSetup(false)
	h.toolDone(mainConv, "call_1")
	h.expectToolDone("call_1")
	h.fromAgy(map[string]any{"jsonrpc": "2.0", "id": 5, "result": map[string]any{"stopReason": "end_turn"}})
	h.expectReply()
	h.hostQuiet(300 * time.Millisecond)

	h2 := newReflHarness(t)
	h2.inboxSetup(true)
	h2.toolDone(mainConv, "e7093314-b7cc-45c2-8b41-3b0457d68911:call_5") // a sub-agent's: left to its mirror
	h2.toolDone(forkConv, "f1")
	h2.expectToolDone("f1")
	h2.hostQuiet(300 * time.Millisecond)

	h2.fromHost(map[string]any{"jsonrpc": "2.0", "method": "session/cancel", "params": map[string]any{"sessionId": mainConv}})
	h2.expectAgy("session/cancel")
	h2.toolDone(mainConv, "call_2")
	h2.expectToolDone("call_2")
	h2.hostQuiet(300 * time.Millisecond)
	h2.fromAgy(map[string]any{"jsonrpc": "2.0", "id": 5, "result": map[string]any{"stopReason": "cancelled"}})
	if res := h2.expectReply(); res["stopReason"] != "cancelled" {
		t.Fatalf("reply: %v", res)
	}
	h2.hostQuiet(300 * time.Millisecond)
}
