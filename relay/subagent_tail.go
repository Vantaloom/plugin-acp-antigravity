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
	"sort"
	"strings"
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

func (r *Relay) watchSubagent(ctx context.Context, sessionID, toolCallID, prompt string) {
	path := r.findSubagentTranscript(ctx, sessionID, prompt)
	if path == "" {
		return // not found in time: the dispatch row stays a plain row
	}
	r.tailSubagent(ctx, sessionID, toolCallID, path)
}

func transcriptPath(root, convID string) string {
	return filepath.Join(root, convID, ".system_generated", "logs", "transcript.jsonl")
}

// findSubagentTranscript waits for the transcript whose first step is this task sent by this caller.
func (r *Relay) findSubagentTranscript(ctx context.Context, sessionID, prompt string) string {
	prompt = strings.TrimSpace(prompt)
	rejected := map[string]bool{}
	deadline := time.Now().Add(findTimeout)
	for time.Now().Before(deadline) {
		for _, root := range r.roots {
			if st, err := os.Stat(filepath.Join(root, sessionID)); err != nil || !st.IsDir() {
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
				if !e.IsDir() || id == sessionID || rejected[root+"|"+id] {
					continue
				}
				st, err := os.Stat(transcriptPath(root, id))
				if err != nil {
					continue
				}
				cands = append(cands, cand{id, st.ModTime()})
			}
			sort.Slice(cands, func(i, j int) bool { return cands[i].mod.After(cands[j].mod) })
			for _, c := range cands {
				first, complete := firstLine(transcriptPath(root, c.id))
				if !complete {
					continue // being written: look again next time
				}
				var row transcript.LogRow
				if json.Unmarshal(first, &row) != nil || row.Type != "SYSTEM_MESSAGE" ||
					!strings.Contains(row.Content, "sender="+sessionID) || !strings.Contains(row.Content, "content="+prompt) {
					rejected[root+"|"+c.id] = true
					continue
				}
				r.mu.Lock()
				taken := r.claimed[c.id]
				if !taken {
					r.claimed[c.id] = true
				}
				r.mu.Unlock()
				if !taken {
					return transcriptPath(root, c.id)
				}
			}
		}
		select {
		case <-ctx.Done():
			return ""
		case <-time.After(pollInterval):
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
	subID      string
	pending    []string // calls waiting for their result step, in order
	lastReply  bool     // the last thing sent was reply text (the next reply starts a new paragraph)
	ended      bool
}

func (r *Relay) tailSubagent(ctx context.Context, sessionID, toolCallID, path string) {
	st := &subagentStream{
		r: r, sessionID: sessionID, toolCallID: toolCallID,
		subID: filepath.Base(filepath.Dir(filepath.Dir(filepath.Dir(path)))),
	}
	var offset int64
	for {
		rows, next := readNewRows(path, offset)
		offset = next
		if len(rows) > 0 {
			for _, row := range rows {
				st.step(row)
			}
			switch last := rows[len(rows)-1]; {
			case strings.EqualFold(strings.TrimSpace(last.Status), "CANCELED"):
				st.end("stopped") // killed (manage_subagents) or its call cancelled: nothing follows
			case last.Type == "PLANNER_RESPONSE" && len(last.ToolCalls) == 0 && len(st.pending) == 0:
				st.end("completed")
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(pollInterval):
		}
	}
}

// readNewRows reads the complete lines after offset.
func readNewRows(path string, offset int64) ([]transcript.LogRow, int64) {
	f, err := os.Open(path)
	if err != nil {
		return nil, offset
	}
	defer f.Close()
	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		return nil, offset
	}
	data, err := io.ReadAll(f)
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
	case "PLANNER_RESPONSE":
		st.ended = false
		if th := strings.TrimSpace(row.Thinking); th != "" {
			st.r.emitUpdate(st.sessionID, map[string]any{
				"sessionUpdate": "agent_thought_chunk",
				"content":       map[string]any{"type": "text", "text": th},
				"_meta":         st.meta(nil),
			})
		}
		if reply := strings.TrimSpace(row.Content); reply != "" {
			if st.lastReply {
				reply = "\n\n" + reply
			}
			st.r.emitUpdate(st.sessionID, map[string]any{
				"sessionUpdate": "agent_message_chunk",
				"content":       map[string]any{"type": "text", "text": reply},
				"_meta":         st.meta(nil),
			})
			st.lastReply = true
		}
		for i, tc := range row.ToolCalls {
			id := fmt.Sprintf("%s-%d-%d", st.subID, row.StepIndex, i)
			st.pending = append(st.pending, id)
			st.lastReply = false
			st.r.emitUpdate(st.sessionID, map[string]any{
				"sessionUpdate": "tool_call",
				"toolCallId":    id,
				"title":         tc.Name,
				"kind":          "other",
				"status":        "in_progress",
				"rawInput":      transcript.DecodeToolArgs(tc.Args),
				"_meta":         st.meta(map[string]any{"toolName": tc.Name}),
			})
		}
	default:
		// A call's result step.
		if len(st.pending) == 0 {
			return
		}
		id := st.pending[0]
		st.pending = st.pending[1:]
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

// end tells the host the sub-agent is done (it is woken again by a later step).
func (st *subagentStream) end(how string) {
	if st.ended {
		return
	}
	st.ended = true
	st.lastReply = false
	st.pending = nil
	st.r.emitUpdate(st.sessionID, map[string]any{
		"sessionUpdate": "agent_message_chunk",
		"_meta":         st.meta(map[string]any{acp.MetaSubagentEnded: how}),
	})
}
