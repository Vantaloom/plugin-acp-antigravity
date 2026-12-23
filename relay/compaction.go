package relay

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"vantaloom.dev/plugins/acp-antigravity/transcript"
	"vantaloom.dev/sdk/go/acp"
)

// agy compacts a conversation by itself when it gets long, and says nothing of it on ACP: only its transcript has a
// CHECKPOINT step, with the summary the model goes on with. The relay reports that step to the host with its summary.
// Without it the host would hand the whole old conversation over again when the agent is started anew.
//
// Since 1.6 agy also runs /compact as a prompt (it lists the command). The host's session/compact becomes that, so the
// conversation stays in its agy session. Earlier versions do not have it: the host's request goes to agy, which does not
// know the method, and the host summarizes the conversation into a new session.

const (
	compactPoll   = 100 * time.Millisecond
	compactFailed = "上下文压缩失败"
)

var summaryTagRe = regexp.MustCompile(`(?s)<summary>(.*)</summary>`)

// compaction is a /compact the host asked for, while it runs.
type compaction struct {
	done  bool
	fold  transcript.LogRow
	reply strings.Builder // what agy said meanwhile: why it did not compact
}

// compactionSummary is what a CHECKPOINT step leaves of the conversation: the model's summary, then the user's requests
// agy lists before it. The words around them (when it was made, where agy's log files are) are for agy's own model.
func compactionSummary(content string) string {
	body := strings.TrimSpace(content)
	if i := strings.LastIndex(body, "\n# Conversation Logs"); i >= 0 {
		body = strings.TrimSpace(body[:i])
	}
	requests := strings.Index(body, "# User Requests")
	m := summaryTagRe.FindStringSubmatchIndex(body)
	if m == nil {
		if requests > 0 {
			body = body[requests:]
		}
		return strings.TrimSpace(body)
	}
	summary := strings.TrimSpace(body[m[2]:m[3]])
	if requests < 0 || requests > m[0] {
		return summary
	}
	asked := body[requests:m[0]]
	if i := strings.Index(asked, "<analysis>"); i >= 0 {
		asked = asked[:i]
	}
	asked = strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(asked), "# Previous Session Summary:"))
	return summary + "\n\n" + asked
}

// compacted handles a CHECKPOINT step of a conversation.
func (r *Relay) compacted(c *conversation, row transcript.LogRow) {
	c.mu.Lock()
	c.foldCost = row.InputTokens + row.CacheReadTokens
	pre, agyID, asked := c.used, c.agyID, c.compacting
	c.used = 0 // the next request measures what is left
	if asked != nil {
		asked.done, asked.fold = true, row
	}
	c.mu.Unlock()
	if asked != nil {
		return // compact reports it
	}
	if pre == 0 {
		pre = row.InputTokens + row.CacheReadTokens
	}
	r.reportCompaction(agyID, row, "auto", pre)
}

func compactionID(agyID string, step int) string { return fmt.Sprintf("%s-checkpoint-%d", agyID, step) }

func (r *Relay) reportCompaction(agyID string, row transcript.LogRow, trigger string, pre uint64) {
	id := compactionID(agyID, row.StepIndex)
	if trigger == "auto" {
		// agy only tells when it is over; the start gives this compaction an entry of its own.
		r.emitUpdate(agyID, map[string]any{
			"sessionUpdate": "context_compaction", "toolCallId": id, "title": "正在压缩上下文…", "status": "in_progress",
			"_meta": map[string]any{"trigger": trigger, "preTokens": pre},
		})
	}
	r.emitUpdate(agyID, map[string]any{
		"sessionUpdate": "context_compaction", "toolCallId": id, "title": "上下文已压缩", "status": "completed",
		"_meta": map[string]any{"trigger": trigger, "preTokens": pre, "summary": compactionSummary(row.Content)},
	})
}

// noteUsage takes the context size agy reports. false: it is the summary request's own size, reported after the
// compaction it made; the context is measured by the next request.
func (c *conversation) noteUsage(used uint64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	fold := c.foldCost
	c.foldCost = 0
	if fold > 0 && used >= fold {
		return false
	}
	c.used = used
	return true
}

// interceptCompact answers the host's session/compact with agy's own /compact, when agy has it.
func (r *Relay) interceptCompact(f *rpcFrame) bool {
	if f.Method != acp.MethodSessionCompact || len(f.ID) == 0 {
		return false
	}
	var p acp.SessionCompactParams
	if json.Unmarshal(f.Params, &p) != nil {
		return false
	}
	c := r.conv.get(p.SessionID)
	if c == nil {
		return false
	}
	c.mu.Lock()
	can := c.canCompact && c.compacting == nil
	c.mu.Unlock()
	if !can {
		return false
	}
	go func() {
		res, err := r.compact(c, strings.TrimSpace(p.Instructions))
		if err != nil {
			r.replyHost(f.ID, nil, &acp.RPCError{Code: acp.CodeInternalError, Message: err.Error()})
			return
		}
		r.replyHost(f.ID, res, nil)
	}()
	return true
}

// refuseWhileCompacting: a /compact only summarizes. What agy goes on to do after it is refused, not asked about.
func (r *Relay) refuseWhileCompacting(line []byte) bool {
	if !bytes.Contains(line, []byte(acp.MethodSessionRequestPermission)) {
		return false
	}
	var f rpcFrame
	if json.Unmarshal(line, &f) != nil || f.Method != acp.MethodSessionRequestPermission {
		return false
	}
	c := r.conv.get(paramSessionID(f.Params))
	if c == nil || !c.isCompacting() {
		return false
	}
	r.answerAgy(f.ID, map[string]any{"outcome": map[string]any{"outcome": "cancelled"}}, nil)
	return true
}

func (r *Relay) compact(c *conversation, instructions string) (acp.SessionCompactResult, error) {
	if err := r.reviveAgy(); err != nil {
		return acp.SessionCompactResult{}, err
	}
	r.catchUp(c)
	run := &compaction{}
	c.beginRound("") // what follows the last round is a point to go back to, too
	c.mu.Lock()
	c.compacting = run
	agyID, pre := c.agyID, c.used
	c.mu.Unlock()
	r.emitUpdate(agyID, map[string]any{
		"sessionUpdate": "context_compaction", "title": "正在压缩上下文…", "status": "in_progress",
		"_meta": map[string]any{"trigger": "manual", "preTokens": pre},
	})
	command := "/compact"
	if instructions != "" {
		command += " " + instructions
	}
	ended := make(chan struct{})
	var res acp.SessionPromptResult
	var err error
	go func() {
		defer close(ended)
		err = r.callAgy(context.Background(), acp.MethodSessionPrompt, map[string]any{
			"sessionId": agyID, "prompt": []acp.ContentBlock{acp.TextBlock(command)},
		}, &res)
	}()
	// With instructions agy goes on to answer the command as if it were a message: the turn ends at the summary.
	stopped := false
	for waiting := true; waiting; {
		select {
		case <-ended:
			waiting = false
		case <-time.After(compactPoll):
			r.catchUp(c)
			c.mu.Lock()
			folded := run.done
			c.mu.Unlock()
			if folded && !stopped {
				stopped = true
				r.notifyAgy(acp.MethodSessionCancel, map[string]any{"sessionId": agyID})
			}
		}
	}
	r.catchUp(c)
	r.refl.endCalls(agyID)
	c.mu.Lock()
	c.compacting = nil
	done, row, said := run.done, run.fold, strings.TrimSpace(run.reply.String())
	c.mu.Unlock()
	switch {
	case done:
		if pre == 0 {
			pre = row.InputTokens + row.CacheReadTokens
		}
		r.reportCompaction(agyID, row, "manual", pre)
		// What is left is measured by the next request; agy gives no count for it.
		return acp.SessionCompactResult{Compacted: true, PreTokens: pre}, nil
	case err == nil && res.StopReason == "cancelled":
		return acp.SessionCompactResult{PreTokens: pre}, nil
	case err == nil && said != "":
		err = errors.New(strings.TrimSpace(strings.TrimPrefix(said, "⚠")))
	case err == nil:
		err = errors.New("agy 没有压缩这个会话，也没有说明原因")
	}
	r.emitUpdate(agyID, map[string]any{
		"sessionUpdate": "context_compaction", "title": compactFailed, "detail": err.Error(), "status": "failed",
		"_meta": map[string]any{"trigger": "manual"},
	})
	return acp.SessionCompactResult{}, err
}
