package relay

import (
	"bytes"
	"encoding/json"
	"log"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"vantaloom.dev/plugins/acp-antigravity/transcript"
	"vantaloom.dev/sdk/go/acp"
)

// conversation is one host session as the relay follows it in agy. The host keeps the id it was given at session/new;
// agy's own session changes when a rollback moves the conversation into a fork (rollback.go).
type conversation struct {
	mu        sync.Mutex
	hostID    string
	agyID     string
	cwd       string
	newParams json.RawMessage // what the host opened it with: a fork or a resume gets the same
	modes     []string
	model     string
	settings  []hostSetting // the mode, model and options the host set since, for an agy that was started again

	rounds   []roundStart
	lastStep int    // the newest step of agy's session, -1 before the first
	used     uint64 // the size of the last request, as measured

	canCompact bool        // agy offers /compact here
	compacting *compaction // a /compact the host asked for is running
	foldCost   uint64      // the size of the summary request agy is about to report as the context's
	limit      int         // the window an error of this turn named (context_limit.go)

	countsTokens bool // the model service reports token counts
	answerBroke  bool // the latest answer broke off (broken_answer.go)

	logMu     sync.Mutex // one reader at a time, and what it finds goes out in order
	logRoot   string     // the brain folder agy keeps it under, "" until it wrote something
	logOffset int64
}

// hostSetting is a session/set_* request of the host.
type hostSetting struct {
	key    string
	method string
	params json.RawMessage
}

// conversations finds a session by agy's id for it.
type conversations struct {
	mu      sync.RWMutex
	byAgy   map[string]*conversation
	toAgy   map[string]string // host id -> agy id, only where they differ
	toHost  map[string]string
	retired map[string]bool // agy sessions a rollback left behind
}

func (cs *conversations) init() {
	cs.byAgy = map[string]*conversation{}
	cs.toAgy = map[string]string{}
	cs.toHost = map[string]string{}
	cs.retired = map[string]bool{}
}

func (cs *conversations) get(agyID string) *conversation {
	cs.mu.RLock()
	defer cs.mu.RUnlock()
	return cs.byAgy[agyID]
}

func (cs *conversations) all() []*conversation {
	cs.mu.RLock()
	defer cs.mu.RUnlock()
	out := make([]*conversation, 0, len(cs.byAgy))
	for _, c := range cs.byAgy {
		out = append(out, c)
	}
	return out
}

func (cs *conversations) add(c *conversation) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	cs.byAgy[c.agyID] = c
	delete(cs.retired, c.agyID)
}

// move: the conversation goes on in another agy session.
func (cs *conversations) move(c *conversation, agyID string) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(cs.byAgy, c.agyID)
	delete(cs.toHost, c.agyID)
	cs.retired[c.agyID] = true
	c.agyID = agyID
	cs.byAgy[agyID] = c
	cs.toAgy[c.hostID] = agyID
	cs.toHost[agyID] = c.hostID
}

func (cs *conversations) isRetired(agyID string) bool {
	cs.mu.RLock()
	defer cs.mu.RUnlock()
	return cs.retired[agyID]
}

var sessionIDFieldRe = regexp.MustCompile(`"sessionId"\s*:\s*"([^"\\]+)"`)

// translateIDs rewrites a message's sessionId fields (a sessionId quoted inside a text has escaped quotes and stays).
func (cs *conversations) translateIDs(line []byte, toAgy bool) []byte {
	cs.mu.RLock()
	defer cs.mu.RUnlock()
	ids := cs.toHost
	if toAgy {
		ids = cs.toAgy
	}
	if len(ids) == 0 {
		return line
	}
	return sessionIDFieldRe.ReplaceAllFunc(line, func(field []byte) []byte {
		id := string(sessionIDFieldRe.FindSubmatch(field)[1])
		if other := ids[id]; other != "" {
			return []byte(`"sessionId":"` + other + `"`)
		}
		return field
	})
}

// noteSession keeps what a session the host opened was opened with.
func (r *Relay) noteSession(params, result json.RawMessage) {
	var p struct {
		SessionID string `json:"sessionId"`
		Cwd       string `json:"cwd"`
	}
	_ = json.Unmarshal(params, &p)
	var res struct {
		SessionID string `json:"sessionId"`
		Models    struct {
			CurrentModelID string `json:"currentModelId"`
		} `json:"models"`
		Modes struct {
			AvailableModes []struct {
				ID string `json:"id"`
			} `json:"availableModes"`
		} `json:"modes"`
	}
	_ = json.Unmarshal(result, &res)
	id := firstNonEmpty(res.SessionID, p.SessionID)
	if id == "" {
		return
	}
	c := &conversation{hostID: id, agyID: id, cwd: p.Cwd, newParams: params, lastStep: -1, model: res.Models.CurrentModelID}
	for _, m := range res.Modes.AvailableModes {
		if mode := strings.TrimSpace(m.ID); mode != "" {
			c.modes = append(c.modes, mode)
		}
	}
	// A session that was opened again starts behind what agy wrote before.
	c.logMu.Lock()
	for _, row := range r.newRows(c) {
		c.lastStep = max(c.lastStep, row.StepIndex)
	}
	c.logMu.Unlock()
	r.conv.add(c)
}

// openParams: the parameters of a request that opens this conversation again (session/resume, session/fork): the
// folder, MCP servers and options the host gave session/new.
func (c *conversation) openParams(agyID string) map[string]any {
	params := map[string]any{}
	dec := json.NewDecoder(bytes.NewReader(c.newParams))
	dec.UseNumber()
	_ = dec.Decode(&params)
	params["sessionId"] = agyID
	params["cwd"] = c.cwd
	if params["mcpServers"] == nil {
		params["mcpServers"] = []any{}
	}
	return params
}

// noteSetting remembers a mode, model or option the host set.
func (c *conversation) noteSetting(method string, params json.RawMessage) {
	var p struct {
		ConfigID string `json:"configId"`
		ModelID  string `json:"modelId"`
		Value    any    `json:"value"`
	}
	_ = json.Unmarshal(params, &p)
	s := hostSetting{key: method + "|" + p.ConfigID, method: method, params: params}
	c.mu.Lock()
	defer c.mu.Unlock()
	if model, _ := p.Value.(string); p.ConfigID == "model" && model != "" {
		c.model = model
	} else if p.ModelID != "" {
		c.model = p.ModelID
	}
	c.settings = append(slices.DeleteFunc(c.settings, func(old hostSetting) bool { return old.key == s.key }), s)
}

// session is agy's id for it now.
func (c *conversation) session() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.agyID
}

// noteStep: agy's session has reached this step.
func (c *conversation) noteStep(step int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lastStep = max(c.lastStep, step)
}

func (c *conversation) isNewStep(step int) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return step > c.lastStep
}

func (c *conversation) isCompacting() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.compacting != nil
}

// collectReply keeps what agy says during the host's /compact from the conversation: true when it did.
func (c *conversation) collectReply(kind, text string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.compacting == nil {
		return false
	}
	if kind == "agent_message_chunk" {
		c.compacting.reply.WriteString(text)
	}
	return true
}

// messageStep reads agy's message id ("step-12", since 1.6): the step of its session a message belongs to.
func messageStep(messageID string) (int, bool) {
	n, ok := strings.CutPrefix(messageID, "step-")
	if !ok {
		return 0, false
	}
	step, err := strconv.Atoi(n)
	return step, err == nil
}

// newRows reads what agy added to the conversation's transcript. Callers hold c.logMu.
func (r *Relay) newRows(c *conversation) []transcript.LogRow {
	agyID := c.session()
	if c.logRoot == "" || !fileExists(transcriptPath(c.logRoot, agyID)) {
		found := false
		for _, root := range r.roots {
			if fileExists(transcriptPath(root, agyID)) {
				c.logRoot, found = root, true
				break
			}
		}
		if !found {
			return nil
		}
	}
	rows, next := readNewRows(transcriptPath(c.logRoot, agyID), c.logOffset)
	c.logOffset = next
	return rows
}

// catchUp passes on what agy says only in its transcript: that it compacted, that a model request failed and is tried
// again, and that a sub-agent failed. forward calls it before the first line that follows such a step, so the host gets
// everything in the order it happened.
func (r *Relay) catchUp(c *conversation) {
	c.logMu.Lock()
	defer c.logMu.Unlock()
	for _, row := range r.newRows(c) {
		c.noteStep(row.StepIndex)
		c.noteAnswer(row)
		switch row.Type {
		case "CHECKPOINT":
			r.compacted(c, r.wholeRow(c, row))
		case "SYSTEM_MESSAGE":
			r.noteSubagentFailure(row.Content)
		case "ERROR_MESSAGE":
			if update := retryUpdate(row); update != nil {
				r.emitUpdate(c.session(), update)
			}
		}
	}
}

// wholeRow is the row with the text transcript.jsonl shortened.
func (r *Relay) wholeRow(c *conversation, row transcript.LogRow) transcript.LogRow {
	return wholeRow(transcriptPath(c.logRoot, c.session()), row)
}

func wholeRow(path string, row transcript.LogRow) transcript.LogRow {
	if len(row.TruncatedFields) == 0 {
		return row
	}
	full := filepath.Join(filepath.Dir(path), "transcript_full.jsonl")
	mark := []byte(`"step_index":` + strconv.Itoa(row.StepIndex))
	// agy writes the two files one after the other.
	for try := 0; try < 10; try++ {
		if try > 0 {
			time.Sleep(50 * time.Millisecond)
		}
		data, _ := readTail(full, 0)
		for _, l := range bytes.Split(data, []byte{'\n'}) {
			var whole transcript.LogRow
			if bytes.Contains(l, mark) && json.Unmarshal(l, &whole) == nil && whole.StepIndex == row.StepIndex && whole.Type == row.Type {
				row.Content, row.Thinking = whole.Content, whole.Thinking
				return row
			}
		}
	}
	log.Printf("[acp-antigravity] step %d is shortened in agy's transcript and its full text was not found in %s", row.StepIndex, filepath.Base(full))
	return row
}

// nativeDirUpdate tells the host the folder agy keeps this conversation's files in.
func (r *Relay) nativeDirUpdate(c *conversation) {
	agyID := c.session()
	if c.logRoot == "" {
		return
	}
	r.emitUpdate(agyID, acp.NativeDirsUpdate([]acp.NativeDirReport{{
		Path: filepath.Join(c.logRoot, agyID), Label: "Antigravity · brain", ReadOnly: r.userHome,
	}}))
}
