package relay

import "vantaloom.dev/plugins/acp-antigravity/transcript"

// An answer that broke off. agy tries again when its own connection breaks. When the one behind the model gateway
// does, the gateway can only say so in the stream it has begun, and agy passes over that: it takes half an answer for
// the end of the work. In its transcript such an answer has no token counts, which a model service sends last. The relay
// then has agy go on in the same turn, the way it hands over what the user sends meanwhile (inbox_steer.go).

const (
	brokenAnswerTries  = 3
	goOnAfterBreak     = "Your last message broke off because the connection to the model service was lost. Go on from there and finish the work."
	brokenAnswerReason = "和模型服务的连接断了，回复没有收完"
)

// noteAnswer follows whether the model's latest answer arrived whole. A service that never counts tokens tells nothing.
func (c *conversation) noteAnswer(row transcript.LogRow) {
	if row.Type != "PLANNER_RESPONSE" || row.Model == "" {
		return
	}
	counted := row.InputTokens+row.CacheReadTokens+row.OutputTokens > 0
	c.mu.Lock()
	defer c.mu.Unlock()
	c.answerBroke = !counted && c.countsTokens && len(row.ToolCalls) == 0
	c.countsTokens = c.countsTokens || counted
}

// afterBrokenAnswer is what a turn that ends on a broken answer still needs: true = agy is to go on (try n), and once
// it was asked often enough the host reads why the work stopped.
func (r *Relay) afterBrokenAnswer(t *hostTurn) bool {
	c := r.conv.get(t.sessionID)
	if c == nil {
		return false
	}
	r.catchUp(c)
	c.mu.Lock()
	broke := c.answerBroke
	c.mu.Unlock()
	if !broke {
		return false
	}
	ip := &r.inbox
	ip.mu.Lock()
	again := t.broken < brokenAnswerTries && !t.cancelled
	if again {
		t.broken++
	}
	n, cancelled := t.broken, t.cancelled
	ip.mu.Unlock()
	switch {
	case again:
		r.emitUpdate(t.sessionID, map[string]any{
			"sessionUpdate": "api_retry",
			"content":       map[string]any{"type": "text", "text": brokenAnswerReason},
			"_meta":         map[string]any{"attempt": n, "maxRetries": brokenAnswerTries},
		})
	case !cancelled:
		// The way agy itself reports an error (LaunchDraft.ErrorReplyMarker).
		r.emitUpdate(t.sessionID, map[string]any{
			"sessionUpdate": "agent_message_chunk",
			"content":       map[string]any{"type": "text", "text": "\n⚠ " + brokenAnswerReason},
		})
	}
	return again
}
