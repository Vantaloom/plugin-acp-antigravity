package relay

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"strings"
	"sync"
	"time"

	"vantaloom.dev/sdk/go/acp"
)

// L83: what the user sends while agy works (interjections, mail from other sessions, notices) reaches agy mid-turn,
// the way agy's own CLI takes a message typed while it works. agy 1.5.0's notes: `agy acp` supports "steering a running
// turn by sending another prompt" — a second `session/prompt` on a session whose prompt runs joins that turn and the
// model reads it after its current step (agy frames it: "The user sent this message while you were working. Reply to
// it, continue any unfinished work it does not replace, …"). agy refuses one while the running prompt "is waiting for a
// permission or question answer" or "is being cancelled".
//
// The relay — the one process between the host and agy — pulls the host inbox (`_vantaloom/inbox/take`) and steers
// with what it got, only when the host advertised the inbox at initialize and only for a session the host prompted:
//
//   - step: one of the session's own tool calls finished (tool_call / tool_call_update completed or failed) while the
//     host's prompt runs and nothing of the session waits on the user (an agy permission request or question);
//   - end: agy answered the host's prompt with end_turn. The answer is held; what the take brings goes to agy as a
//     prompt (the same host turn goes on), and only when nothing came is the answer forwarded.
//
// The host's answer is forwarded only once nothing the relay sent into the turn is open. agy may answer the host's
// prompt before a steer (the steering prompt takes over the rest of the turn, or the turn ended just as the steer came
// and agy runs it right after): the answer then waits and goes with the last steer's outcome (stop reason, usage), so
// the host's turn spans everything agy did with what it was given. A steer agy refuses or that cannot be written goes
// back to the host (`_vantaloom/inbox/return`): the items return to the inbox unread and follow with the next turn.
// Interjections stay retractable until a take reads them. agy's own sub-agents and the danger-reflection forks never
// take: a sub-agent's calls shown on its caller ("<sub-agent id>:call_N") are skipped before this, forks are prompted by
// the relay, not the host, and their lines never pass through forward.

const (
	relayHostIDPrefix = "vtl-relay-host-"
	inboxTakeTimeout  = 10 * time.Second
)

// inboxPull is the relay's part of the inbox.
type inboxPull struct {
	mu        sync.Mutex
	enabled   bool                          // the host advertised `_meta["vantaloom/inbox"]` at initialize
	turns     map[string]*hostTurn          // session -> the host's running prompt
	byPrompt  map[string]*hostTurn          // host session/prompt id -> its turn (until its answer is forwarded)
	asks      map[string]string             // agy request id -> session: agy waits on the user (permission, question)
	hostCalls map[string]chan injectedReply // relay request id -> waiter (the relay's requests to the host)
	seq       uint64
}

// hostTurn is one host session/prompt the relay follows.
type hostTurn struct {
	sessionID string
	promptKey string
	steers    int             // relay prompts sent into this turn and not answered yet
	taking    bool            // a take (and the write of its steer) is under way
	cancelled bool            // the host sent session/cancel: nothing more goes in
	held      []byte          // agy's answer to the host's prompt, waiting
	heldFrame rpcFrame        // the same, parsed
	heldAt    uint64          // its line number on agy's output
	last      json.RawMessage // the result of the last steer agy answered after held (the turn's latest outcome)
	lastAt    uint64          // its line number on agy's output
	released  bool            // the answer went to the host
	broken    int             // how often agy was asked to go on after an answer that broke off (broken_answer.go)
}

func (ip *inboxPull) init() {
	ip.turns = map[string]*hostTurn{}
	ip.byPrompt = map[string]*hostTurn{}
	ip.asks = map[string]string{}
	ip.hostCalls = map[string]chan injectedReply{}
}

// noteHostForInbox follows the host's side: the inbox extension at initialize, the host's prompts and cancels, and its
// answers to agy's questions and permission requests.
func (r *Relay) noteHostForInbox(line []byte) {
	ip := &r.inbox
	ip.mu.Lock()
	waitingAsks := len(ip.asks) > 0
	ip.mu.Unlock()
	if !bytes.Contains(line, []byte(`"initialize"`)) && !bytes.Contains(line, []byte(`"session/prompt"`)) &&
		!bytes.Contains(line, []byte(`"session/cancel"`)) && !waitingAsks {
		return
	}
	var f rpcFrame
	if json.Unmarshal(bytes.TrimSpace(line), &f) != nil {
		return
	}
	ip.mu.Lock()
	defer ip.mu.Unlock()
	switch f.Method {
	case acp.MethodInitialize:
		var p acp.InitializeParams
		_ = json.Unmarshal(f.Params, &p)
		ip.enabled = acp.ClientSupportsInbox(p.ClientCapabilities)
	case acp.MethodSessionPrompt:
		sid := paramSessionID(f.Params)
		if !ip.enabled || sid == "" || len(f.ID) == 0 {
			return
		}
		if old := ip.turns[sid]; old != nil {
			old.cancelled = true // a new prompt of the host's own: the old one takes nothing more
		}
		t := &hostTurn{sessionID: sid, promptKey: idKey(f.ID)}
		ip.turns[sid] = t
		ip.byPrompt[t.promptKey] = t
	case acp.MethodSessionCancel:
		if t := ip.turns[paramSessionID(f.Params)]; t != nil {
			t.cancelled = true
		}
	case "":
		delete(ip.asks, idKey(f.ID))
	}
}

// noteAgyAsk remembers an agy request that waits on the user (agy refuses a steer meanwhile).
func (r *Relay) noteAgyAsk(line []byte) {
	if !bytes.Contains(line, []byte(acp.MethodSessionRequestPermission)) && !bytes.Contains(line, []byte(acp.MethodElicitationCreate)) {
		return
	}
	var f rpcFrame
	if json.Unmarshal(bytes.TrimSpace(line), &f) != nil || len(f.ID) == 0 ||
		(f.Method != acp.MethodSessionRequestPermission && f.Method != acp.MethodElicitationCreate) {
		return
	}
	if sid := paramSessionID(f.Params); sid != "" {
		r.inbox.mu.Lock()
		r.inbox.asks[idKey(f.ID)] = sid
		r.inbox.mu.Unlock()
	}
}

// stopTurns: agy is gone. Nothing more is handed to the turns that ran, and those without an answer are over.
func (ip *inboxPull) stopTurns() {
	ip.mu.Lock()
	defer ip.mu.Unlock()
	for id, t := range ip.byPrompt {
		t.cancelled = true
		if t.held == nil {
			delete(ip.byPrompt, id)
			if ip.turns[t.sessionID] == t {
				delete(ip.turns, t.sessionID)
			}
		}
	}
	ip.asks = map[string]string{}
}

func (ip *inboxPull) askingLocked(sessionID string) bool {
	for _, sid := range ip.asks {
		if sid == sessionID {
			return true
		}
	}
	return false
}

// toolEnded: one of the session's own tool calls finished — take the inbox for the next step.
func (r *Relay) toolEnded(sessionID string) {
	ip := &r.inbox
	ip.mu.Lock()
	t := ip.turns[sessionID]
	// Once agy answered the host's prompt the turn goes on only under a steer of the relay's (the end take covers the
	// rest).
	running := t != nil && (t.held == nil || t.steers > 0)
	ok := ip.enabled && running && !t.cancelled && !t.taking && !ip.askingLocked(sessionID)
	if ok {
		t.taking = true
	}
	ip.mu.Unlock()
	if ok {
		go r.takeAndSteer(t, "step")
	}
}

// isToolEnd: a tool_call / tool_call_update that finishes a call.
func isToolEnd(kind string, status any) bool {
	s, _ := status.(string)
	return (kind == "tool_call" || kind == "tool_call_update") && (s == "completed" || s == "failed")
}

// holdPromptReply takes agy's answer to a host prompt the relay follows: it waits until nothing of the relay is open
// in the turn and the end take found nothing (settle). handled = not forwarded now.
func (r *Relay) holdPromptReply(line []byte) bool {
	ip := &r.inbox
	ip.mu.Lock()
	following := len(ip.byPrompt) > 0
	ip.mu.Unlock()
	if !following || bytes.Contains(line, []byte(`"method"`)) {
		return false
	}
	var f rpcFrame
	if json.Unmarshal(bytes.TrimSpace(line), &f) != nil || f.Method != "" || len(f.ID) == 0 {
		return false
	}
	ip.mu.Lock()
	t := ip.byPrompt[idKey(f.ID)]
	if t == nil || t.held != nil || t.released {
		ip.mu.Unlock()
		return false
	}
	t.held = append([]byte(nil), line...)
	t.heldFrame = f
	t.heldAt = r.agyLines.Load() // forward runs on the reading goroutine: this line's number
	ip.mu.Unlock()
	r.settle(t)
	return true
}

// settle runs whenever something of the turn finished once agy has answered the host's prompt: with nothing of the
// relay open, it takes the inbox for the end (when the turn ended normally and the user did not stop it) or forwards
// the answer.
func (r *Relay) settle(t *hostTurn) {
	ip := &r.inbox
	ip.mu.Lock()
	if t.held == nil || t.steers > 0 || t.taking || t.released {
		ip.mu.Unlock()
		return
	}
	if ip.enabled && !t.cancelled && t.endedNormallyLocked() {
		t.taking = true
		ip.mu.Unlock()
		go r.takeAndSteer(t, "end")
		return
	}
	ip.mu.Unlock()
	r.release(t)
}

// endedNormallyLocked: the turn's latest outcome is end_turn (no stop reason counts as end_turn, as for the host).
func (t *hostTurn) endedNormallyLocked() bool {
	if t.heldFrame.Error != nil {
		return false
	}
	res := t.last
	if res == nil {
		res = t.heldFrame.Result
	}
	var out struct {
		StopReason string `json:"stopReason"`
	}
	_ = json.Unmarshal(res, &out)
	return out.StopReason == "" || out.StopReason == "end_turn"
}

// release forwards agy's answer to the host's prompt, with the last steer's outcome when there was one.
func (r *Relay) release(t *hostTurn) {
	ip := &r.inbox
	ip.mu.Lock()
	if t.released || t.held == nil {
		ip.mu.Unlock()
		return
	}
	t.released = true
	line := t.mergedReplyLocked()
	delete(ip.byPrompt, t.promptKey)
	if ip.turns[t.sessionID] == t {
		delete(ip.turns, t.sessionID)
		// agy closes a prompt's permission requests and questions when the prompt ends: none may block the next turn.
		for id, sid := range ip.asks {
			if sid == t.sessionID {
				delete(ip.asks, id)
			}
		}
	}
	ip.mu.Unlock()
	r.write(line)
}

// mergedReplyLocked: the held answer; a successful one carries the last steer's result fields (stopReason, usage, …).
func (t *hostTurn) mergedReplyLocked() []byte {
	if t.heldFrame.Error != nil || t.last == nil {
		return t.held
	}
	var res, last map[string]any
	dec := json.NewDecoder(bytes.NewReader(t.heldFrame.Result))
	dec.UseNumber()
	if dec.Decode(&res) != nil || res == nil {
		res = map[string]any{}
	}
	dec = json.NewDecoder(bytes.NewReader(t.last))
	dec.UseNumber()
	if dec.Decode(&last) != nil {
		return t.held
	}
	for k, v := range last {
		res[k] = v
	}
	raw, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": t.heldFrame.ID, "result": res})
	if err != nil {
		return t.held
	}
	return append(raw, '\n')
}

// takeAndSteer takes the inbox at this moment and, when something came, prompts agy with it.
func (r *Relay) takeAndSteer(t *hostTurn, moment string) {
	ip := &r.inbox
	res, err := r.takeInbox(t.sessionID, moment)
	if err != nil {
		// The items stay in the host's inbox: they go at the next step or with the next turn.
		log.Printf("[acp-antigravity] inbox take (%s) for %s: %v", moment, t.sessionID, err)
	}
	text := strings.TrimSpace(res.Text)
	if text == "" && moment == "end" && r.afterBrokenAnswer(t) {
		text = goOnAfterBreak
	}
	ip.mu.Lock()
	t.taking = false
	refuse := ""
	if text != "" {
		switch {
		case t.cancelled:
			refuse = "the turn was stopped before agy got it"
		case t.released:
			refuse = "the turn had already ended"
		case t.held != nil && t.steers == 0 && !t.endedNormallyLocked():
			refuse = "the turn ended without finishing" // an error, a refusal, the token limit: not continued
		default:
			t.steers++ // before the write: an answer to the host's prompt arriving now must wait for this steer
		}
	}
	ip.mu.Unlock()
	switch {
	case text == "" && moment == "end":
		r.release(t) // nothing came at the end: the turn is over
	case text == "":
		r.settle(t)
	case refuse != "":
		if text != goOnAfterBreak {
			r.returnTake(t.sessionID, res.TakeID, refuse)
		}
		r.settle(t)
	default:
		r.steer(t, text, res.TakeID)
	}
}

// steer sends what the take brought into agy's turn as a prompt and waits for agy's answer to it.
func (r *Relay) steer(t *hostTurn, text, takeID string) {
	rep, err := r.callAgyReply(context.Background(), acp.MethodSessionPrompt, map[string]any{
		"sessionId": t.sessionID,
		"prompt":    []acp.ContentBlock{acp.TextBlock(text)},
	})
	ip := &r.inbox
	ip.mu.Lock()
	t.steers--
	// The turn's latest outcome: a steer agy answered after it answered the host's prompt (the steer carried the turn
	// on); one answered before that (agy took it into the host's running prompt) ended nothing.
	if err == nil && len(rep.result) > 0 && t.held != nil && rep.at > t.heldAt && rep.at > t.lastAt {
		t.last, t.lastAt = rep.result, rep.at
	}
	ip.mu.Unlock()
	if err != nil {
		// agy refused it (waiting on the user, being cancelled) or never got it: the host shows it unread again and
		// hands it to the next turn — never read in the workbench while agy did not see it.
		log.Printf("[acp-antigravity] steer %s with the inbox: %v", t.sessionID, err)
		if text != goOnAfterBreak {
			r.returnTake(t.sessionID, takeID, "session/prompt: "+err.Error())
		}
	}
	r.settle(t)
}

// takeInbox asks the host for what arrived while the turn runs (acp.MethodVantaloomInboxTake).
func (r *Relay) takeInbox(sessionID, moment string) (acp.InboxTakeResult, error) {
	ctx, cancel := context.WithTimeout(context.Background(), inboxTakeTimeout)
	defer cancel()
	var res acp.InboxTakeResult
	err := r.callHost(ctx, acp.MethodVantaloomInboxTake, acp.InboxTakeParams{SessionID: sessionID, Moment: moment}, &res)
	return res, err
}

// returnTake hands a take agy did not get back to the host (acp.MethodVantaloomInboxReturn).
func (r *Relay) returnTake(sessionID, takeID, reason string) {
	if strings.TrimSpace(takeID) == "" {
		log.Printf("[acp-antigravity] the host did not name the take for %s; it cannot be put back", sessionID)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), inboxTakeTimeout)
	defer cancel()
	if err := r.callHost(ctx, acp.MethodVantaloomInboxReturn, acp.InboxReturnParams{SessionID: sessionID, TakeID: takeID, Reason: reason}, nil); err != nil {
		log.Printf("[acp-antigravity] returning an undelivered take for %s: %v", sessionID, err)
	}
}

// callHost sends the relay's own request to the host and waits for its answer (PumpHost hands it over).
func (r *Relay) callHost(ctx context.Context, method string, params any, out any) error {
	ip := &r.inbox
	ip.mu.Lock()
	ip.seq++
	id := fmt.Sprintf("%s%d", relayHostIDPrefix, ip.seq)
	ch := make(chan injectedReply, 1)
	ip.hostCalls[`"`+id+`"`] = ch
	ip.mu.Unlock()
	forget := func() {
		ip.mu.Lock()
		delete(ip.hostCalls, `"`+id+`"`)
		ip.mu.Unlock()
	}
	raw, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": id, "method": method, "params": params})
	if err != nil {
		forget()
		return err
	}
	r.write(append(raw, '\n'))
	select {
	case rep := <-ch:
		if rep.err != nil {
			return fmt.Errorf("host %s: %s", method, rep.err.Message)
		}
		if out != nil && len(rep.result) > 0 {
			return json.Unmarshal(rep.result, out)
		}
		return nil
	case <-ctx.Done():
		forget()
		return ctx.Err()
	}
}

// interceptHostAnswer takes the host's answer to one of the relay's own requests (never forwarded to agy, also when
// the relay stopped waiting for it).
func (r *Relay) interceptHostAnswer(line []byte) bool {
	if !bytes.Contains(line, []byte(relayHostIDPrefix)) {
		return false
	}
	var f rpcFrame
	if json.Unmarshal(bytes.TrimSpace(line), &f) != nil || f.Method != "" || !strings.HasPrefix(idKey(f.ID), `"`+relayHostIDPrefix) {
		return false
	}
	ip := &r.inbox
	ip.mu.Lock()
	ch, ok := ip.hostCalls[idKey(f.ID)]
	delete(ip.hostCalls, idKey(f.ID))
	ip.mu.Unlock()
	if ok {
		ch <- injectedReply{result: f.Result, err: f.Error}
	} else {
		log.Printf("[acp-antigravity] a late host answer to %s was dropped", idKey(f.ID))
	}
	return true
}
