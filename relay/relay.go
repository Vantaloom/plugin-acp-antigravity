// Package relay sits between Vantaloom's ACP host and agy (`agy acp --stdio`): every message passes through, with
// three additions agy does not make itself.
//
//   - agy names a tool at the top level of its tool_call updates (`"name": "run_command"`), where no ACP client looks;
//     the relay copies it into `_meta.toolName` so the host recognises agy's tools (and its sub-agent dispatch).
//   - agy runs a sub-agent (invoke_subagent) in the background and shows the client nothing of it but the dispatch
//     row; its steps go only to its own transcript (brain/<id>/.system_generated/logs/transcript.jsonl). The relay
//     finds that transcript and streams it to the host as the dispatch's sub-agent updates (`_meta.parentToolCallId`),
//     so the sub-agent gets a live read-only mirror like Claude Code's and Codex's (G9). A sub-agent call agy shows on
//     the caller's session itself (one waiting for approval, "<sub-agent id>:call_N") is left to the mirror; the
//     approval request stays with the caller.
//   - agy's background commands (run_command past WaitMsBeforeAsync) exist only in its transcript and task logs; the
//     relay answers the host's `_vantaloom/tasks/*` from them and ends one in agy's process tree (H8).
//   - agy does not pull the host's inbox; the relay takes it when a tool call ends and when the turn would end, and
//     steers what came into agy's running turn with a second `session/prompt` (inbox_steer.go, L83).
package relay

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"

	"vantaloom.dev/sdk/go/acp"
	"vantaloom.dev/sdk/go/proc"
)

// Options: agy's executable and its arguments (as the adapter would have launched it).
type Options struct {
	AgyPath string
	Args    []string
}

// Serve runs agy with the relay in front of it on this process's stdin / stdout until agy exits or ctx ends.
func Serve(ctx context.Context, opts Options) error {
	home, _ := os.UserHomeDir()
	agyInR, agyInW := io.Pipe()
	agyOutR, agyOutW := io.Pipe()
	mp, err := proc.Start(ctx, proc.Spec{
		Path:   opts.AgyPath,
		Args:   opts.Args,
		Env:    os.Environ(),
		Stdin:  agyInR,
		Stdout: agyOutW,
		Stderr: os.Stderr,
	})
	if err != nil {
		return err
	}
	rctx, cancel := context.WithCancel(ctx)
	defer cancel()
	r := New(os.Stdout, BrainRoots(home, opts.Args))
	r.agyPID = mp.PID()
	go func() {
		r.PumpHost(os.Stdin, agyInW) // the host's background-task requests are answered here (background_tasks.go)
		_ = agyInW.Close()
	}()
	go func() {
		<-mp.Done()
		_ = agyOutW.Close()
	}()
	r.Pump(rctx, agyOutR)
	err = mp.Wait()
	r.removeLeftovers() // reflection fork files agy held until it exited
	return err
}

// Relay forwards agy's output to the host, adding tool names and sub-agent updates.
type Relay struct {
	outMu sync.Mutex
	out   io.Writer
	roots []string

	mu       sync.Mutex
	watching map[string]bool // dispatch toolCallId -> a watcher runs
	claimed  map[string]bool // sub-agent conversation ids already tied to a dispatch

	// agyPID: agy's process (its background commands run below it, task_stop.go).
	agyPID int
	// tracks: per session, its background commands read from its transcript (background_tasks.go).
	tasksMu sync.Mutex
	tracks  map[string]*taskTrack

	// agyIn: agy's stdin, shared by the host's lines and the relay's own requests (fork_reflection.go).
	agyMu sync.Mutex
	agyIn io.Writer
	// refl: danger reflection through agy's session/fork (fork_reflection.go).
	refl reflectionState
	// inbox: the host's inbox taken mid-turn and steered into agy's running turn (inbox_steer.go).
	inbox inboxPull
	// agyLines numbers agy's output lines (which of two answers came later).
	agyLines atomic.Uint64
}

func New(out io.Writer, brainRoots []string) *Relay {
	r := &Relay{out: out, roots: brainRoots, watching: map[string]bool{}, claimed: map[string]bool{}, tracks: map[string]*taskTrack{}}
	r.refl.init()
	r.inbox.init()
	return r
}

// Pump forwards every line agy writes, until it stops writing.
func (r *Relay) Pump(ctx context.Context, agyOut io.Reader) {
	br := bufio.NewReaderSize(agyOut, 1<<20)
	for {
		line, err := br.ReadBytes('\n')
		if len(line) > 0 {
			r.agyLines.Add(1)
			r.forward(ctx, line)
		}
		if err != nil {
			return
		}
	}
}

func (r *Relay) write(line []byte) {
	r.outMu.Lock()
	defer r.outMu.Unlock()
	_, _ = r.out.Write(line)
}

// forward passes one line through, naming agy's tools and starting a watcher for each sub-agent it launches.
func (r *Relay) forward(ctx context.Context, line []byte) {
	if handled, rewritten := r.interceptAgyLine(line); handled {
		return
	} else if rewritten != nil {
		r.write(rewritten)
		return
	}
	// The inbox (inbox_steer.go): agy's answer to the host's prompt may wait; a question or permission request of agy's
	// blocks steering until the host answers it.
	if r.holdPromptReply(line) {
		return
	}
	r.noteAgyAsk(line)
	trimmed := bytes.TrimSpace(line)
	if !bytes.Contains(trimmed, []byte(`"session/update"`)) || !bytes.Contains(trimmed, []byte(`"toolCallId"`)) {
		r.write(line)
		return
	}
	var msg map[string]any
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	if dec.Decode(&msg) != nil || msg["method"] != acp.MethodSessionUpdate {
		r.write(line)
		return
	}
	params, _ := msg["params"].(map[string]any)
	update, _ := params["update"].(map[string]any)
	kind, _ := update["sessionUpdate"].(string)
	name, _ := update["name"].(string)
	if kind != "tool_call" && kind != "tool_call_update" {
		r.write(line)
		return
	}
	// A sub-agent's call shown on its caller's session (agy does this for one waiting for approval): its mirror
	// already has it from the transcript; the approval itself (session/request_permission) stays with the caller.
	sessionID, _ := params["sessionId"].(string)
	if toolCallID, _ := update["toolCallId"].(string); isSubagentCallID(toolCallID, sessionID) {
		return
	}
	if isToolEnd(kind, update["status"]) {
		defer r.toolEnded(sessionID) // after the line went out: the host sees the call end before what follows it
	}
	if strings.TrimSpace(name) == "" {
		r.write(line)
		return
	}
	meta, _ := update["_meta"].(map[string]any)
	if meta == nil {
		meta = map[string]any{}
	}
	if _, has := meta["toolName"]; !has {
		meta["toolName"] = name
		update["_meta"] = meta
	}
	out, err := json.Marshal(msg)
	if err != nil {
		r.write(line)
		return
	}
	r.write(append(out, '\n'))

	if name == "invoke_subagent" && update["status"] == "completed" {
		toolCallID, _ := update["toolCallId"].(string)
		prompt := ""
		for _, k := range []string{"rawInput", "args"} {
			if in, ok := update[k].(map[string]any); ok {
				if p, ok := in["Prompt"].(string); ok && strings.TrimSpace(p) != "" {
					prompt = p
					break
				}
			}
		}
		r.startWatch(ctx, sessionID, toolCallID, prompt)
	}
}

// subAgentCallRe: agy names a sub-agent's call "<its conversation id>:<call id>" when it shows it on the caller's
// session (checked with agy 1.5.x in approval mode: "e7093314-b7cc-45c2-8b41-3b0457d68911:call_5").
var subAgentCallRe = regexp.MustCompile(`^([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}):`)

func isSubagentCallID(toolCallID, sessionID string) bool {
	m := subAgentCallRe.FindStringSubmatch(strings.TrimSpace(toolCallID))
	return m != nil && !strings.EqualFold(m[1], strings.TrimSpace(sessionID))
}

func (r *Relay) startWatch(ctx context.Context, sessionID, toolCallID, prompt string) {
	if strings.TrimSpace(sessionID) == "" || strings.TrimSpace(toolCallID) == "" || strings.TrimSpace(prompt) == "" {
		return
	}
	r.mu.Lock()
	if r.watching[toolCallID] {
		r.mu.Unlock()
		return
	}
	r.watching[toolCallID] = true
	r.mu.Unlock()
	go r.watchSubagent(ctx, sessionID, toolCallID, prompt)
}

// emitUpdate sends one session/update of the caller's session (a sub-agent's, tagged with its dispatch).
func (r *Relay) emitUpdate(sessionID string, update map[string]any) {
	raw, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"method":  acp.MethodSessionUpdate,
		"params":  map[string]any{"sessionId": sessionID, "update": update},
	})
	if err != nil {
		return
	}
	r.write(append(raw, '\n'))
}
