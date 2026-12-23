package relay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"slices"
	"strconv"
	"strings"
	"time"

	"vantaloom.dev/sdk/go/acp"
)

// Rollback inside agy. agy has no command to take rounds back, but since 1.6 its session/fork takes the message to fork
// after: the new session holds the conversation up to the end of the round with that message, also when agy compacted
// since. A retry or a rollback moves the conversation into such a fork and closes the session it was in, so agy goes on
// with exactly what it had, instead of the digest of the history the host would hand to a new process.
//
// Where a round began is noted for every round, whatever becomes of it: a failed or stopped one is what people retry.

const (
	rollbackTimeout = 12 * time.Second // the host waits 15 s
	noStep          = -1
	noSuchStep      = 1 << 30
)

// roundStart is where a round begins in agy's session.
type roundStart struct {
	roundID string // "": the host's /compact
	before  int    // the last step before it, noStep at the beginning of the session
}

// beginRound notes a prompt of the host. Several prompts of one round (an interjection, a retry in place) are one.
func (c *conversation) beginRound(roundID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if n := len(c.rounds); n > 0 && roundID != "" && c.rounds[n-1].roundID == roundID {
		return
	}
	c.rounds = append(c.rounds, roundStart{roundID: roundID, before: c.lastStep})
}

// roundsKept is how many of the noted rounds a rollback leaves. false: agy never had the place it goes to.
func roundsKept(rounds []roundStart, p acp.SessionRollbackParams) (int, bool) {
	first := slices.IndexFunc(rounds, func(s roundStart) bool { return s.roundID == p.RoundID })
	if p.Inclusive && first >= 0 {
		return first, true
	}
	kept := p.KeptRoundIDs
	if !p.Inclusive && !slices.Contains(kept, p.RoundID) {
		kept = append(slices.Clone(kept), p.RoundID)
	}
	// Otherwise what stays ends with the last round agy knows of those that do, and with the /compacts after it that
	// stay as well: the host has a round for one, agy was not told its id.
	for i := len(rounds) - 1; i >= 0; i-- {
		at := slices.Index(kept, rounds[i].roundID)
		if rounds[i].roundID == "" || at < 0 {
			continue
		}
		keep := i + 1
		for more := len(kept) - at - 1; more > 0 && keep < len(rounds) && rounds[keep].roundID == ""; more-- {
			keep++
		}
		return keep, true
	}
	return 0, false
}

// interceptRollback answers the host's session/rollback.
func (r *Relay) interceptRollback(f *rpcFrame) bool {
	if f.Method != acp.MethodSessionRollback || len(f.ID) == 0 {
		return false
	}
	go func() {
		var p acp.SessionRollbackParams
		if err := json.Unmarshal(f.Params, &p); err != nil {
			r.replyHost(f.ID, nil, &acp.RPCError{Code: acp.CodeInvalidParams, Message: err.Error()})
			return
		}
		handled, err := r.rollBack(p)
		if err != nil {
			r.replyHost(f.ID, nil, &acp.RPCError{Code: acp.CodeInternalError, Message: err.Error()})
			return
		}
		r.replyHost(f.ID, acp.SessionRollbackResult{Handled: handled}, nil)
	}()
	return true
}

// rollBack takes the conversation back to where a round began (or ended). false: agy cannot go there by itself, and the
// host starts a new process from its own history.
func (r *Relay) rollBack(p acp.SessionRollbackParams) (bool, error) {
	c := r.conv.get(p.SessionID)
	if c == nil {
		return false, nil
	}
	if r.promptRuns(p.SessionID) {
		return false, errors.New("cannot roll back while agy is working")
	}
	if err := r.reviveAgy(); err != nil {
		return false, err
	}
	r.catchUp(c)
	c.mu.Lock()
	old := c.agyID
	keep, known := roundsKept(c.rounds, p)
	before := noStep
	atEnd := known && keep == len(c.rounds)
	if known && !atEnd {
		before = c.rounds[keep].before
	}
	c.mu.Unlock()
	if atEnd {
		return true, nil // what goes never reached agy
	}
	if before == noStep {
		return false, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), rollbackTimeout)
	defer cancel()
	can, err := r.forksAtMessage(ctx, c)
	if err != nil || !can {
		return false, err
	}
	var moveErr error
	if _, err := r.callAgyThen(ctx, acp.MethodSessionFork, forkAt(c.openParams(old), before), func(rep injectedReply) {
		// On the reading goroutine: the fork's own updates come right behind this answer.
		id := repliedSession(rep)
		if id == "" {
			moveErr = errors.New("agy forked the conversation without naming the new session")
			return
		}
		r.conv.move(c, id)
	}); err != nil {
		return false, err
	}
	if moveErr != nil {
		return false, moveErr
	}
	c.mu.Lock()
	c.rounds = slices.Clone(c.rounds[:keep])
	c.lastStep, c.used, c.foldCost = before, 0, 0
	c.mu.Unlock()
	c.logMu.Lock()
	c.logOffset = 0 // agy writes the fork's transcript anew, from its first step of its own
	r.nativeDirUpdate(c)
	c.logMu.Unlock()
	r.closeSession(ctx, old)
	return true, nil
}

// forkAt adds the step a session/fork ends after.
func forkAt(params map[string]any, step int) map[string]any {
	meta, _ := params["_meta"].(map[string]any)
	if meta == nil {
		meta = map[string]any{}
	}
	meta["jetbrains"] = map[string]any{"air": map[string]any{"fork": map[string]any{"messageId": fmt.Sprintf("step-%d", step)}}}
	params["_meta"] = meta
	return params
}

func repliedSession(rep injectedReply) string {
	var res struct {
		SessionID string `json:"sessionId"`
	}
	_ = json.Unmarshal(rep.result, &res)
	return strings.TrimSpace(res.SessionID)
}

// forksAtMessage: agy does not say whether its session/fork takes a message, and a version that does not know the field
// forks the whole conversation without a word. So it is asked once for a message that cannot exist: only a version that
// reads the field refuses.
func (r *Relay) forksAtMessage(ctx context.Context, c *conversation) (bool, error) {
	r.refl.mu.Lock()
	canFork, canClose, known, can := r.refl.forkCap, r.refl.closeCap, r.forkPointsKnown, r.forkPoints
	r.refl.mu.Unlock()
	if !canFork || known {
		return canFork && can, nil
	}
	c.mu.Lock()
	params := forkAt(c.openParams(c.agyID), noSuchStep)
	c.mu.Unlock()
	var stray string
	_, err := r.callAgyThen(ctx, acp.MethodSessionFork, params, func(rep injectedReply) {
		if stray = repliedSession(rep); stray != "" {
			r.collectFork(stray)
		}
	})
	if stray != "" {
		r.discardFork(stray, canClose)
	}
	// "conversation … has no step N to fork at"; any other error says nothing about the field.
	can = err != nil && strings.Contains(err.Error(), strconv.Itoa(noSuchStep))
	if err != nil && !can {
		return false, err
	}
	r.refl.mu.Lock()
	r.forkPointsKnown, r.forkPoints = true, can
	r.refl.mu.Unlock()
	return can, nil
}

// closeSession ends an agy session a rollback left. Its files stay: they are agy's own record.
func (r *Relay) closeSession(ctx context.Context, agyID string) {
	r.refl.mu.Lock()
	can := r.refl.closeCap
	r.refl.mu.Unlock()
	if !can {
		return
	}
	if err := r.callAgy(ctx, acp.MethodSessionClose, map[string]any{"sessionId": agyID}, nil); err != nil {
		log.Printf("[acp-antigravity] close the session a rollback left: %v", err)
	}
}
