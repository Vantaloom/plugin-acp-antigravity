// Package relay sits between Vantaloom's ACP host and agy (`agy acp --stdio`): every message passes through, with
// additions agy does not make itself.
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
//   - agy compacts a conversation without telling the client; the relay reports it with the summary, and runs the host's
//     session/compact as agy's own /compact (compaction.go).
//   - agy tries failed model requests again without a word; the relay shows it (request_retries.go).
//   - agy that ran into a window smaller than it knew is started again with the right one (context_limit.go).
//   - a retry or a rollback goes back inside agy, by a fork of its session (rollback.go), and an agy that exited is
//     started again on the sessions it had (agy_process.go).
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
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"vantaloom.dev/sdk/go/acp"
)

// Options: agy's executable and its arguments (as the adapter would have launched it).
type Options struct {
	AgyPath string
	Args    []string
}

// Serve runs agy with the relay in front of it on this process's stdin / stdout until agy exits or ctx ends.
func Serve(ctx context.Context, opts Options) error {
	home, _ := os.UserHomeDir()
	r := New(os.Stdout, BrainRoots(home, opts.Args))
	r.userHome = flagValue(opts.Args, "--gemini-dir", "--gemini_dir") == ""
	if !r.userHome {
		geminiDir, _ := DataDirs(home, opts.Args)
		r.modelConfig = filepath.Join(geminiDir, "config", "config.json")
	}
	if raw := os.Getenv(EnvSmallWindows); raw != "" {
		if err := json.Unmarshal([]byte(raw), &r.smallWindows); err != nil {
			return fmt.Errorf("%s: %w", EnvSmallWindows, err)
		}
	}
	r.startAgy = func(ctx context.Context) (*agyProcess, error) {
		if at := r.compactAt.Load(); at > 0 {
			return startProcess(ctx, opts, fmt.Sprintf("%s=%d", EnvCompactAt, at))
		}
		return startProcess(ctx, opts)
	}
	return r.run(ctx, os.Stdin)
}

// Relay forwards agy's output to the host, adding tool names and sub-agent updates.
type Relay struct {
	outMu sync.Mutex
	out   io.Writer
	roots []string

	// userHome: agy runs on the user's own files (official subscription), not in a folder of this launch.
	userHome bool
	conv     conversations

	mu        sync.Mutex
	subagents map[string]*subagentStream // dispatch toolCallId -> the sub-agent it started
	claimed   map[string]bool            // sub-agent conversation ids already tied to a dispatch
	failures  map[string]string          // sub-agent conversation id -> why it failed, as agy told the caller

	// tracks: per session, its background commands read from its transcript (background_tasks.go).
	tasksMu sync.Mutex
	tracks  map[string]*taskTrack

	// agyIn: agy's stdin, shared by the host's lines and the relay's own requests (fork_reflection.go).
	agyMu  sync.Mutex
	agyIn  io.Writer
	agy    *agyProcess
	agyPID int  // its background commands run below it (task_stop.go)
	down   bool // it exited and waits to be started again (agy_process.go)

	startAgy   func(context.Context) (*agyProcess, error) // nil: the relay was given agy's pipes
	reviveMu   sync.Mutex
	revived    chan *agyProcess
	initParams json.RawMessage // what the host initialized agy with
	inflightMu sync.Mutex
	inflight   map[string]hostRequest // host request id -> what agy still has to answer

	// A model whose window is smaller than agy was told (context_limit.go).
	smallWindows map[string]uint64
	modelConfig string       // agy's model list, "" when agy runs on the user's own files
	compactAt   atomic.Int64 // the size at which the next agy compacts, 0 = where agy does by itself
	outdated    atomic.Bool  // agy has to start again before it goes on

	// forkPoints: agy's session/fork takes a message to end at (rollback.go; under refl.mu).
	forkPointsKnown, forkPoints bool
	// refl: danger reflection through agy's session/fork (fork_reflection.go).
	refl reflectionState
	// inbox: the host's inbox taken mid-turn and steered into agy's running turn (inbox_steer.go).
	inbox inboxPull
	// agyLines numbers agy's output lines (which of two answers came later).
	agyLines atomic.Uint64
	lastLine atomic.Int64 // when agy last wrote one, Unix ms (request_retries.go)
}

func New(out io.Writer, brainRoots []string) *Relay {
	r := &Relay{
		out: out, roots: brainRoots,
		subagents: map[string]*subagentStream{}, claimed: map[string]bool{}, failures: map[string]string{},
		tracks:   map[string]*taskTrack{},
		revived:  make(chan *agyProcess, 2),
		inflight: map[string]hostRequest{},
	}
	r.conv.init()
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
			r.lastLine.Store(time.Now().UnixMilli())
			r.forward(ctx, line)
		}
		if err != nil {
			return
		}
	}
}

// write sends the host a line, with the session ids it knows.
func (r *Relay) write(line []byte) {
	line = r.conv.translateIDs(line, false)
	r.outMu.Lock()
	defer r.outMu.Unlock()
	_, _ = r.out.Write(line)
}

// forward passes one line through, naming agy's tools and starting a watcher for each sub-agent it launches.
func (r *Relay) forward(ctx context.Context, line []byte) {
	if handled, rewritten := r.interceptAgyLine(line); handled {
		return
	} else if rewritten != nil {
		line = rewritten
	}
	// The inbox (inbox_steer.go): agy's answer to the host's prompt may wait; a question or permission request of agy's
	// blocks steering until the host answers it.
	if !bytes.Contains(line, []byte(`"method"`)) {
		r.noteReply(line)
		if !r.holdPromptReply(line) {
			r.write(line)
		}
		return
	}
	if r.refuseWhileCompacting(line) {
		return
	}
	line = nameAskedCall(line)
	r.noteAgyAsk(line)
	if !bytes.Contains(line, []byte(`"session/update"`)) {
		r.write(line)
		return
	}
	if !bytes.Contains(line, []byte(`"toolCallId"`)) {
		if r.noteUpdate(line) {
			r.write(r.withRealWindow(line))
		}
		return
	}
	msg, ok := decodeMessage(line)
	if !ok || msg["method"] != acp.MethodSessionUpdate {
		r.write(line)
		return
	}
	params, _ := msg["params"].(map[string]any)
	update, _ := params["update"].(map[string]any)
	kind, _ := update["sessionUpdate"].(string)
	if kind != "tool_call" && kind != "tool_call_update" {
		r.write(line)
		return
	}
	// A sub-agent's call shown on its caller's session (agy does this for one waiting for approval): its mirror
	// already has it from the transcript; the approval itself (session/request_permission) stays with the caller.
	sessionID, _ := params["sessionId"].(string)
	toolCallID, _ := update["toolCallId"].(string)
	if isSubagentCallID(toolCallID, sessionID) {
		return
	}
	if c := r.conv.get(sessionID); c != nil {
		if kind == "tool_call" {
			r.catchUp(c)
		}
		if c.isCompacting() {
			return
		}
	} else if r.conv.isRetired(sessionID) {
		return
	}
	ended := isToolEnd(kind, update["status"])
	r.refl.noteCall(sessionID, toolCallID, ended)
	if ended {
		defer r.toolEnded(sessionID) // after the line went out: the host sees the call end before what follows it
	}
	nameMCPCall(update)
	name, _ := update["name"].(string)
	if strings.TrimSpace(name) == "" {
		r.write(line)
		return
	}
	nameTool(update)
	r.write(encodeMessage(msg, line))

	if name == "invoke_subagent" && update["status"] == "completed" {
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

// noteUpdate takes what the relay needs from an update that is no tool call. false: it is not for the host.
func (r *Relay) noteUpdate(line []byte) bool {
	var msg struct {
		Params struct {
			SessionID string `json:"sessionId"`
			Update    struct {
				Kind      string `json:"sessionUpdate"`
				MessageID string `json:"messageId"`
				Content   struct {
					Text string `json:"text"`
				} `json:"content"`
				Used     uint64 `json:"used"`
				Commands []struct {
					Name string `json:"name"`
				} `json:"availableCommands"`
			} `json:"update"`
		} `json:"params"`
	}
	if json.Unmarshal(line, &msg) != nil {
		return true
	}
	u := msg.Params.Update
	c := r.conv.get(msg.Params.SessionID)
	if c == nil {
		return !r.conv.isRetired(msg.Params.SessionID)
	}
	switch u.Kind {
	case "available_commands_update":
		can := false
		for _, cmd := range u.Commands {
			can = can || cmd.Name == "compact"
		}
		c.mu.Lock()
		c.canCompact = can
		c.mu.Unlock()
		return true
	case "agent_message_chunk", "agent_thought_chunk":
		if limit := namedLimit(u.Content.Text); limit > 0 {
			c.mu.Lock()
			c.limit = limit
			c.mu.Unlock()
		}
		if step, ok := messageStep(u.MessageID); ok && c.isNewStep(step) {
			r.catchUp(c)
			c.noteStep(step)
		}
		return !c.collectReply(u.Kind, u.Content.Text)
	case "usage_update":
		r.catchUp(c)
		return c.noteUsage(u.Used) && !c.isCompacting()
	}
	return true
}

// subAgentCallRe: agy names a sub-agent's call "<its conversation id>:<call id>" when it shows it on the caller's
// session (checked with agy 1.5.x in approval mode: "e7093314-b7cc-45c2-8b41-3b0457d68911:call_5").
var subAgentCallRe = regexp.MustCompile(`^([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}):`)

func isSubagentCallID(toolCallID, sessionID string) bool {
	m := subAgentCallRe.FindStringSubmatch(strings.TrimSpace(toolCallID))
	return m != nil && !strings.EqualFold(m[1], strings.TrimSpace(sessionID))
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
