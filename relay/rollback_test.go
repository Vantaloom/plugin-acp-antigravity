package relay

import (
	"encoding/json"
	"strings"
	"testing"

	"vantaloom.dev/sdk/go/acp"
)

func TestRoundsKept(t *testing.T) {
	rounds := []roundStart{{"r1", -1}, {"r2", 1}, {"", 5}, {"r3", 7}, {"r3-again", 9}}
	for name, c := range map[string]struct {
		p     acp.SessionRollbackParams
		keep  int
		known bool
	}{
		"a round and what follows":            {acp.SessionRollbackParams{RoundID: "r2", Inclusive: true, KeptRoundIDs: []string{"r1"}}, 1, true},
		"what follows a round":                {acp.SessionRollbackParams{RoundID: "r3-again", KeptRoundIDs: []string{"r1", "r2", "c", "r3-again"}}, 5, true},
		"after a round, its /compact too":     {acp.SessionRollbackParams{RoundID: "r2", KeptRoundIDs: []string{"r1", "r2"}}, 2, true},
		"what follows a /compact":             {acp.SessionRollbackParams{RoundID: "c", KeptRoundIDs: []string{"r1", "r2", "c"}}, 3, true},
		"the /compact and what follows":       {acp.SessionRollbackParams{RoundID: "c", Inclusive: true, KeptRoundIDs: []string{"r1", "r2"}}, 2, true},
		"a message that never reached agy":    {acp.SessionRollbackParams{RoundID: "x", Inclusive: true, KeptRoundIDs: []string{"r1", "r2", "c", "r3-again"}}, 5, true},
		"rounds of a process before this one": {acp.SessionRollbackParams{RoundID: "x", Inclusive: true, KeptRoundIDs: []string{"a", "b"}}, 0, false},
	} {
		keep, known := roundsKept(rounds, c.p)
		if keep != c.keep || known != c.known {
			t.Errorf("%s: keeps %d (%v), want %d (%v)", name, keep, known, c.keep, c.known)
		}
	}
}

// prompt runs one round against the fake agy.
func (h *reflHarness) prompt(id int, roundID string, step int) {
	h.fromHost(map[string]any{"jsonrpc": "2.0", "id": id, "method": "session/prompt", "params": map[string]any{"sessionId": mainConv,
		"_meta": map[string]any{"roundId": roundID}, "prompt": []any{}}})
	h.agyReads()
	h.writeTranscript("transcript.jsonl", map[string]any{"step_index": step, "type": "USER_INPUT"}, map[string]any{"step_index": step + 1, "type": "PLANNER_RESPONSE"})
	h.fromAgy(map[string]any{"jsonrpc": "2.0", "id": id, "result": map[string]any{"stopReason": "end_turn"}})
	h.hostReads()
}

func forkStep(req map[string]any) string {
	raw, _ := json.Marshal(req["params"].(map[string]any)["_meta"])
	var m struct {
		Jetbrains struct {
			Air struct {
				Fork struct {
					MessageID string `json:"messageId"`
				} `json:"fork"`
			} `json:"air"`
		} `json:"jetbrains"`
	}
	_ = json.Unmarshal(raw, &m)
	return m.Jetbrains.Air.Fork.MessageID
}

func (h *reflHarness) askRollback(id int, roundID string, kept ...string) {
	h.fromHost(map[string]any{"jsonrpc": "2.0", "id": id, "method": "session/rollback", "params": acp.SessionRollbackParams{SessionID: mainConv,
		RoundID: roundID, Inclusive: true, RemainingRounds: len(kept), KeptRoundIDs: kept}})
}

// The conversation moves into a fork of agy's session; the host goes on with the session id it has.
func TestRollbackMovesIntoAFork(t *testing.T) {
	h := newReflHarness(t)
	hello := h.setup(true, []string{"default"})
	caps, _ := json.Marshal(hello)
	if want := `"rollback":{}`; !strings.Contains(string(caps), want) {
		t.Fatalf("the host is not told that a rollback is possible: %s", caps)
	}
	h.prompt(10, "r1", 0)
	h.prompt(11, "r2", 2)
	h.askRollback(12, "r2", "r1")
	probe := h.agyReads()
	h.fromAgy(map[string]any{"jsonrpc": "2.0", "id": probe["id"], "error": map[string]any{"code": -32602, "message": "conversation has no " + forkStep(probe) + " to fork at: no step 1073741824"}})
	fork := h.agyReads()
	if fork["method"] != "session/fork" || forkStep(fork) != "step-1" {
		t.Fatalf("agy was asked %v", fork)
	}
	h.fromAgy(map[string]any{"jsonrpc": "2.0", "id": fork["id"], "result": map[string]any{"sessionId": forkConv}})
	h.fromAgy(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{"sessionId": forkConv, "update": map[string]any{"sessionUpdate": "available_commands_update"}}})
	if closing := h.agyReads(); closing["method"] != "session/close" || paramSessionOf(closing) != mainConv {
		t.Fatalf("the session it left: %v", closing)
	} else {
		h.fromAgy(map[string]any{"jsonrpc": "2.0", "id": closing["id"], "result": map[string]any{}})
	}
	for {
		m := h.hostReads()
		if m["method"] != nil {
			if paramSessionOf(m) != mainConv {
				t.Fatalf("the host got an id it does not know: %v", m)
			}
			continue
		}
		if res, _ := m["result"].(map[string]any); m["id"] != float64(12) || res["handled"] != true {
			t.Fatalf("the rollback was answered %v", m)
		}
		break
	}
	h.fromHost(map[string]any{"jsonrpc": "2.0", "id": 13, "method": "session/prompt", "params": map[string]any{"sessionId": mainConv, "prompt": []any{}}})
	if next := h.agyReads(); paramSessionOf(next) != forkConv {
		t.Fatalf("the next prompt went to %v", next)
	}
}

// An agy that does not read the message id forks the whole conversation: that is no rollback, and the fork goes.
func TestRollbackNeedsAForkAtAMessage(t *testing.T) {
	h := newReflHarness(t)
	h.setup(true, []string{"default"})
	h.prompt(10, "r1", 0)
	h.prompt(11, "r2", 2)
	h.askRollback(12, "r2", "r1")
	probe := h.agyReads()
	h.fromAgy(map[string]any{"jsonrpc": "2.0", "id": probe["id"], "result": map[string]any{"sessionId": forkConv}})
	closing := h.agyReads()
	if closing["method"] != "session/close" || paramSessionOf(closing) != forkConv {
		t.Fatalf("the useless fork stays: %v", closing)
	}
	h.fromAgy(map[string]any{"jsonrpc": "2.0", "id": closing["id"], "result": map[string]any{}})
	m := h.hostReads()
	if res, _ := m["result"].(map[string]any); m["id"] != float64(12) || res["handled"] != false {
		t.Fatalf("the rollback was answered %v", m)
	}
}

func paramSessionOf(m map[string]any) string {
	params, _ := m["params"].(map[string]any)
	id, _ := params["sessionId"].(string)
	return id
}
