package relay

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"vantaloom.dev/plugins/acp-antigravity/transcript"
	"vantaloom.dev/sdk/go/acp"
)

// How a sub-agent's transcript is found and followed. agy (1.5.x, checked 2026-12-11 with a scripted fake model):
// invoke_subagent completes at once and the sub-agent works in the background in a conversation of its own, next to
// the caller's under the same brain/ folder. Its transcript's first step is the task as a SYSTEM_MESSAGE
// "[Message] … sender=<caller's session id> … content=<Prompt>"; then PLANNER_RESPONSE steps (content, thinking,
// tool_calls whose argument values are JSON-encoded) each followed by one result step per call. The sub-agent is done
// when its last step is a PLANNER_RESPONSE without tool calls (agy then tells the caller it "has gone idle"), and
// stopped when its last step is CANCELED (manage_subagents kill cancels the running step: "Step was canceled", then
// nothing); a message from the caller (send_message) makes it work again in the same transcript.

const (
	findTimeout  = time.Minute
	pollInterval = 300 * time.Millisecond
)

// startWatch follows the sub-agent a dispatch started.
func (r *Relay) startWatch(ctx context.Context, sessionID, toolCallID, prompt string) {
	if strings.TrimSpace(sessionID) == "" || strings.TrimSpace(toolCallID) == "" || strings.TrimSpace(prompt) == "" {
		return
	}
	r.mu.Lock()
	if r.subagents[toolCallID] != nil {
		r.mu.Unlock()
		return
	}
	st := &subagentStream{r: r, sessionID: sessionID, toolCallID: toolCallID, prompt: strings.TrimSpace(prompt), rejected: map[string]bool{}}
	r.subagents[toolCallID] = st
	r.mu.Unlock()
	go func() {
		deadline := time.Now().Add(findTimeout)
		for st.poll() || time.Now().Before(deadline) { // not found in time: the dispatch row stays a plain row
			select {
			case <-ctx.Done():
				return
			case <-time.After(pollInterval):
			}
		}
	}()
}

// finishSubagents brings the session's sub-agents up to date before its turn ends. agy ends a turn only when its
// sub-agents are done; it stops them with a turn the user stopped, and they go with agy itself.
func (r *Relay) finishSubagents(sessionID string, stopped bool) {
	r.mu.Lock()
	var mine []*subagentStream
	for _, st := range r.subagents {
		if st.sessionID == sessionID {
			mine = append(mine, st)
		}
	}
	r.mu.Unlock()
	for _, st := range mine {
		if st.poll() && stopped {
			st.mu.Lock()
			st.end("stopped")
			st.mu.Unlock()
		}
	}
}

// subagentFailedRe: agy tells the caller when a sub-agent's model request failed for good. The sub-agent's own
// transcript just stops.
var subagentFailedRe = regexp.MustCompile(`(?s)subagent .* with id "([0-9a-fA-F-]{36})" encountered an error and has either stopped or failed to start execution: (.*?)\s*</SYSTEM_MESSAGE>`)

func (r *Relay) noteSubagentFailure(message string) {
	m := subagentFailedRe.FindStringSubmatch(message)
	if m == nil {
		return
	}
	r.mu.Lock()
	r.failures[m[1]] = m[2]
	r.mu.Unlock()
}

func (r *Relay) takeSubagentFailure(subID string) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	reason := r.failures[subID]
	delete(r.failures, subID)
	return reason
}

func transcriptPath(root, convID string) string {
	return filepath.Join(root, convID, ".system_generated", "logs", "transcript.jsonl")
}

// find looks for the transcript whose first step is this task sent by this caller.
func (st *subagentStream) find() string {
	r := st.r
	for _, root := range r.roots {
		if fi, err := os.Stat(filepath.Join(root, st.sessionID)); err != nil || !fi.IsDir() {
			continue // not where the caller lives
		}
		entries, err := os.ReadDir(root)
		if err != nil {
			continue
		}
		// Newest first: the sub-agent was just created.
		type cand struct {
			id  string
			mod time.Time
		}
		var cands []cand
		for _, e := range entries {
			id := e.Name()
			if !e.IsDir() || id == st.sessionID || st.rejected[root+"|"+id] {
				continue
			}
			fi, err := os.Stat(transcriptPath(root, id))
			if err != nil {
				continue
			}
			cands = append(cands, cand{id, fi.ModTime()})
		}
		sort.Slice(cands, func(i, j int) bool { return cands[i].mod.After(cands[j].mod) })
		for _, c := range cands {
			first, complete := firstLine(transcriptPath(root, c.id))
			if !complete {
				continue // being written: look again next time
			}
			var row transcript.LogRow
			if json.Unmarshal(first, &row) == nil {
				row = wholeRow(transcriptPath(root, c.id), row) // a long task is shortened in this file
			}
			if row.Type != "SYSTEM_MESSAGE" || !strings.Contains(row.Content, "sender="+st.sessionID) || !strings.Contains(row.Content, "content="+st.prompt) {
				st.rejected[root+"|"+c.id] = true
				continue
			}
			r.mu.Lock()
			taken := r.claimed[c.id]
			r.claimed[c.id] = true
			r.mu.Unlock()
			if !taken {
				return transcriptPath(root, c.id)
			}
		}
	}
	return ""
}

// firstLine reads a file's first line; complete is false until its newline is written.
func firstLine(path string) (line []byte, complete bool) {
	f, err := os.Open(path)
	if err != nil {
		return nil, false
	}
	defer f.Close()
	l, err := bufio.NewReaderSize(f, 64*1024).ReadBytes('\n')
	if err != nil {
		return nil, false
	}
	return bytes.TrimSpace(l), true
}

// subagentStream turns a sub-agent's transcript steps into the caller's sub-agent updates.
type subagentStream struct {
	r          *Relay
	sessionID  string
	toolCallID string
	prompt     string

	mu        sync.Mutex
	rejected  map[string]bool // transcripts that are not this sub-agent's
	path      string          // "" until found
	offset    int64
	subID     string
	pending   []string // calls waiting for their result step, in order
	lastReply bool     // the last thing sent was reply text (the next reply starts a new paragraph)
	ended     bool
}

// poll passes on what the sub-agent did since the last time. false: its transcript is not there yet.
func (st *subagentStream) poll() bool {
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.path == "" {
		if st.path = st.find(); st.path == "" {
			return false
		}
		st.subID = filepath.Base(filepath.Dir(filepath.Dir(filepath.Dir(st.path))))
	}
	rows, next := readNewRows(st.path, st.offset)
	st.offset = next
	for _, row := range rows {
		st.step(row)
	}
	if len(rows) > 0 {
		switch last := rows[len(rows)-1]; {
		case strings.EqualFold(strings.TrimSpace(last.Status), "CANCELED"):
			st.end("stopped") // killed (manage_subagents) or its call cancelled: nothing follows
		case last.Type == "PLANNER_RESPONSE" && len(last.ToolCalls) == 0 && len(st.pending) == 0:
			st.end("completed")
		}
	}
	if reason := st.r.takeSubagentFailure(st.subID); reason != "" {
		st.say(reason)
		st.end("failed")
	}
	return true
}

// readNewRows reads the complete lines after offset.
func readNewRows(path string, offset int64) ([]transcript.LogRow, int64) {
	data, err := readTail(path, offset)
	if err != nil {
		return nil, offset
	}
	cut := bytes.LastIndexByte(data, '\n')
	if cut < 0 {
		return nil, offset
	}
	var rows []transcript.LogRow
	for _, l := range bytes.Split(data[:cut], []byte{'\n'}) {
		var row transcript.LogRow
		if l = bytes.TrimSpace(l); len(l) > 0 && json.Unmarshal(l, &row) == nil {
			rows = append(rows, row)
		}
	}
	return rows, offset + int64(cut) + 1
}

func readTail(path string, offset int64) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		return nil, err
	}
	return io.ReadAll(f)
}

func (st *subagentStream) meta(extra map[string]any) map[string]any {
	m := map[string]any{acp.MetaParentToolCallID: st.toolCallID}
	for k, v := range extra {
		m[k] = v
	}
	return m
}

func (st *subagentStream) step(row transcript.LogRow) {
	switch row.Type {
	case "SYSTEM_MESSAGE", "USER_INPUT":
		// The task (the mirror shows it as the sub-agent's prompt) or a later message from the caller.
		return
	case "CHECKPOINT":
		return // it compacted its own conversation and goes on
	case "ERROR_MESSAGE":
		if update := retryUpdate(row); update != nil {
			update["_meta"] = st.meta(update["_meta"].(map[string]any))
			st.r.emitUpdate(st.sessionID, update)
		}
		return
	case "PLANNER_RESPONSE":
		st.ended = false
		row = wholeRow(st.path, row)
		if th := strings.TrimSpace(row.Thinking); th != "" {
			st.r.emitUpdate(st.sessionID, map[string]any{
				"sessionUpdate": "agent_thought_chunk",
				"content":       map[string]any{"type": "text", "text": th},
				"_meta":         st.meta(nil),
			})
		}
		st.say(row.Content)
		if used := row.InputTokens + row.CacheReadTokens + row.OutputTokens; used > 0 {
			st.r.emitUpdate(st.sessionID, map[string]any{"sessionUpdate": "usage_update", "used": used, "_meta": st.meta(nil)})
		}
		for i, tc := range row.ToolCalls {
			id := fmt.Sprintf("%s-%d-%d", st.subID, row.StepIndex, i)
			st.pending = append(st.pending, id)
			st.lastReply = false
			name, input := tc.Name, transcript.DecodeToolArgs(tc.Args)
			if tool, args, ok := transcript.MCPCall(input); ok && name == transcript.MCPCallTool {
				name, input = tool, args
			}
			st.r.refl.noteCall(st.sessionID, id, false)
			st.r.emitUpdate(st.sessionID, map[string]any{
				"sessionUpdate": "tool_call",
				"toolCallId":    id,
				"title":         name,
				"kind":          "other",
				"status":        "in_progress",
				"rawInput":      input,
				"_meta":         st.meta(map[string]any{"toolName": name}),
			})
		}
	default:
		// A call's result step.
		if len(st.pending) == 0 {
			return
		}
		id := st.pending[0]
		st.pending = st.pending[1:]
		st.r.refl.noteCall(st.sessionID, id, true)
		status := "completed"
		if s := strings.ToUpper(strings.TrimSpace(row.Status)); s != "" && s != "DONE" {
			status = "failed"
		}
		st.r.emitUpdate(st.sessionID, map[string]any{
			"sessionUpdate": "tool_call_update",
			"toolCallId":    id,
			"status":        status,
			"content":       []any{map[string]any{"type": "content", "content": map[string]any{"type": "text", "text": row.Content}}},
			"_meta":         st.meta(nil),
		})
	}
}

// say sends reply text.
func (st *subagentStream) say(text string) {
	text = strings.TrimSpace(text)
	if text == "" {
		return
	}
	if st.lastReply {
		text = "\n\n" + text
	}
	st.r.emitUpdate(st.sessionID, map[string]any{
		"sessionUpdate": "agent_message_chunk",
		"content":       map[string]any{"type": "text", "text": text},
		"_meta":         st.meta(nil),
	})
	st.lastReply = true
}

// end tells the host the sub-agent is done (it is woken again by a later step).
func (st *subagentStream) end(how string) {
	if st.ended {
		return
	}
	st.ended = true
	st.lastReply = false
	for _, id := range st.pending {
		st.r.refl.noteCall(st.sessionID, id, true)
	}
	st.pending = nil
	st.r.emitUpdate(st.sessionID, map[string]any{
		"sessionUpdate": "agent_message_chunk",
		"_meta":         st.meta(map[string]any{acp.MetaSubagentEnded: how}),
	})
}
