package relay

import (
	"bufio"
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"vantaloom.dev/plugins/acp-antigravity/transcript"
	"vantaloom.dev/sdk/go/acp"
	"vantaloom.dev/sdk/go/fsutil"
)

// agy's background commands (H8; measured 2026-12-11 on agy's own transcripts). run_command moves a command to the
// background once it outlives WaitMsBeforeAsync, and agy says so only in its transcript:
//
//   - the call's result row: "Tool is running as a background task with task id: <session>/task-N",
//     "Task Description: <command>", "Task logs are available at: file:///…/tasks/task-N.log";
//   - when it ends, a SYSTEM_MESSAGE: `Task id "<session>/task-N" finished with result:` … "Command exited with code
//     N." — or `was canceled with result` —, and a `Task "<id>" cancelled.` result when the model killed it;
//   - its output goes to task-N.log as it runs.
//
// The relay answers the host's `_vantaloom/tasks/list` and `_vantaloom/tasks/output` itself from those (agy has no
// such methods); `_vantaloom/tasks/stop` ends the command in agy's own process tree (task_stop.go).

var (
	bgStartRe  = regexp.MustCompile(`Tool is running as a background task with task id: (\S+)`)
	bgDescRe   = regexp.MustCompile(`(?s)Task Description: (.*?)\nTask logs are available at: (\S+)`)
	bgEndRe    = regexp.MustCompile(`Task id "([^"]+)" (finished|was canceled) with result:`)
	bgExitRe   = regexp.MustCompile(`Command exited with code (-?\d+)\.`)
	bgCancelRe = regexp.MustCompile(`Task "([^"]+)" cancelled\.`)
)

// maxEndedTasks: ended commands kept per session (the latest).
const maxEndedTasks = 32

type agyTask struct {
	info    acp.AgentTaskInfo
	logPath string
	seq     int
}

// taskTrack follows one session's transcript (read on from where it stopped each time the host asks).
type taskTrack struct {
	path    string
	offset  int64
	partial []byte
	tasks   map[string]*agyTask
	seq     int
}

// sessionTasks brings the session's background commands up to date from its transcript.
func (r *Relay) sessionTasks(sessionID string) (*taskTrack, error) {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return nil, errors.New("sessionId is required")
	}
	tr := r.tracks[sessionID]
	if tr == nil {
		tr = &taskTrack{tasks: map[string]*agyTask{}}
		r.tracks[sessionID] = tr
	}
	if tr.path == "" {
		for _, root := range r.roots {
			if p := transcriptPath(root, sessionID); fileExists(p) {
				tr.path = p
				break
			}
		}
		if tr.path == "" {
			return tr, nil // nothing written yet: no commands
		}
	}
	f, err := os.Open(tr.path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	if _, err := f.Seek(tr.offset, io.SeekStart); err != nil {
		return nil, err
	}
	raw, err := io.ReadAll(f)
	if err != nil {
		return nil, err
	}
	tr.offset += int64(len(raw))
	buf := append(tr.partial, raw...)
	last := bytes.LastIndexByte(buf, '\n')
	if last < 0 {
		tr.partial = buf
		return tr, nil
	}
	tr.partial = append([]byte(nil), buf[last+1:]...)
	sc := bufio.NewScanner(bytes.NewReader(buf[:last+1]))
	sc.Buffer(make([]byte, 0, 1<<20), 64<<20)
	for sc.Scan() {
		var row transcript.LogRow
		if json.Unmarshal(sc.Bytes(), &row) == nil {
			tr.note(row)
		}
	}
	tr.prune()
	return tr, nil
}

func (tr *taskTrack) note(row transcript.LogRow) {
	at := rowTime(row.CreatedAt)
	switch {
	case row.Type == "GENERIC" && strings.Contains(row.Content, "Tool is running as a background task"):
		m := bgStartRe.FindStringSubmatch(row.Content)
		if m == nil || tr.tasks[m[1]] != nil {
			return
		}
		t := &agyTask{info: acp.AgentTaskInfo{ID: m[1], Kind: "run_command", Running: true, StartedAtUnixMs: at}}
		if d := bgDescRe.FindStringSubmatch(row.Content); d != nil {
			t.info.Command = strings.TrimSpace(d[1])
			t.logPath = fileURLPath(d[2])
			t.info.HasOutput = t.logPath != ""
		}
		tr.seq++
		t.seq = tr.seq
		tr.tasks[m[1]] = t
	case row.Type == "SYSTEM_MESSAGE":
		m := bgEndRe.FindStringSubmatchIndex(row.Content)
		if m == nil {
			return
		}
		id, how := row.Content[m[2]:m[3]], row.Content[m[4]:m[5]]
		status := "stopped"
		if how == "finished" {
			status = "completed"
			if x := bgExitRe.FindStringSubmatch(row.Content[m[1]:min(len(row.Content), m[1]+400)]); x != nil {
				if code, _ := strconv.Atoi(x[1]); code != 0 {
					status = "failed"
				}
			}
		}
		tr.end(id, status, at)
	case row.Type == "GENERIC":
		if m := bgCancelRe.FindStringSubmatch(row.Content); m != nil {
			tr.end(m[1], "stopped", at)
		}
	}
}

func (tr *taskTrack) end(id, status string, at int64) {
	t := tr.tasks[id]
	if t == nil || !t.info.Running {
		return
	}
	t.info.Running, t.info.Status, t.info.EndedAtUnixMs = false, status, at
}

func (tr *taskTrack) prune() {
	var ended []*agyTask
	for _, t := range tr.tasks {
		if !t.info.Running {
			ended = append(ended, t)
		}
	}
	if len(ended) <= maxEndedTasks {
		return
	}
	slicesSortBySeq(ended)
	for _, t := range ended[:len(ended)-maxEndedTasks] {
		delete(tr.tasks, t.info.ID)
	}
}

func (tr *taskTrack) list() []acp.AgentTaskInfo {
	all := make([]*agyTask, 0, len(tr.tasks))
	for _, t := range tr.tasks {
		all = append(all, t)
	}
	slicesSortBySeq(all)
	out := make([]acp.AgentTaskInfo, 0, len(all))
	for _, t := range all {
		out = append(out, t.info)
	}
	return out
}

func slicesSortBySeq(ts []*agyTask) {
	slices.SortFunc(ts, func(a, b *agyTask) int { return cmp.Compare(a.seq, b.seq) })
}

// rowTime: a transcript row's created_at in Unix ms (0 when it has none).
func rowTime(s string) int64 {
	t, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(s))
	if err != nil {
		return 0
	}
	return t.UnixMilli()
}

// fileURLPath turns agy's "file:///C:/…/task-1.log" or "file:///Users/…/task-1.log" into a local path.
func fileURLPath(raw string) string {
	return fileURLPathForOS(runtime.GOOS, raw)
}

func fileURLPathForOS(goos, raw string) string {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.Scheme != "file" {
		return ""
	}
	p := u.Path
	if goos == "windows" && len(p) >= 3 && p[0] == '/' && p[2] == ':' {
		p = p[1:]
	}
	return p
}

func fileExists(p string) bool {
	st, err := os.Stat(p)
	return err == nil && !st.IsDir()
}

// answerTasks answers a `_vantaloom/tasks/*` request from the host (ok=false: not one of them, forward it to agy).
func (r *Relay) answerTasks(method string, params json.RawMessage) (result any, rpcErr *acp.RPCError, ok bool) {
	switch method {
	case acp.MethodVantaloomTasksList:
		var p acp.AgentTasksListParams
		if err := json.Unmarshal(params, &p); err != nil {
			return nil, &acp.RPCError{Code: acp.CodeInvalidParams, Message: err.Error()}, true
		}
		r.tasksMu.Lock()
		defer r.tasksMu.Unlock()
		tr, err := r.sessionTasks(p.SessionID)
		if err != nil {
			return nil, &acp.RPCError{Code: acp.CodeInternalError, Message: "read agy's transcript: " + err.Error()}, true
		}
		return acp.AgentTasksListResult{Tasks: tr.list()}, nil, true
	case acp.MethodVantaloomTasksOutput:
		var p acp.AgentTaskOutputParams
		if err := json.Unmarshal(params, &p); err != nil {
			return nil, &acp.RPCError{Code: acp.CodeInvalidParams, Message: err.Error()}, true
		}
		r.tasksMu.Lock()
		tr, err := r.sessionTasks(p.SessionID)
		var logPath string
		if err == nil && tr.tasks[p.TaskID] != nil {
			logPath = tr.tasks[p.TaskID].logPath
		}
		r.tasksMu.Unlock()
		if err != nil {
			return nil, &acp.RPCError{Code: acp.CodeInternalError, Message: "read agy's transcript: " + err.Error()}, true
		}
		if logPath == "" {
			return nil, &acp.RPCError{Code: acp.CodeResourceNotFound, Message: fmt.Sprintf("agy 没有记下这条后台命令的输出位置：%s", p.TaskID)}, true
		}
		tail := p.TailBytes
		if tail <= 0 {
			tail = acp.AgentTaskOutputDefaultTail
		}
		text, truncated, err := fsutil.ReadTail(logPath, tail)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil, &acp.RPCError{Code: acp.CodeResourceNotFound, Message: "输出文件已经不在了：" + logPath}, true
			}
			return nil, &acp.RPCError{Code: acp.CodeInternalError, Message: "读不了输出文件：" + err.Error()}, true
		}
		return acp.AgentTaskOutputResult{Text: text, Truncated: truncated}, nil, true
	case acp.MethodVantaloomTasksStop:
		var p acp.AgentTasksStopParams
		if err := json.Unmarshal(params, &p); err != nil {
			return nil, &acp.RPCError{Code: acp.CodeInvalidParams, Message: err.Error()}, true
		}
		return r.stopTask(p)
	}
	return nil, nil, false
}

// PumpHost forwards the host's lines to agy, answering the `_vantaloom/tasks/*` requests itself and taking the host's
// answers to the relay's own requests (inbox_steer.go).
func (r *Relay) PumpHost(hostIn io.Reader, agyIn io.Writer) {
	r.agyMu.Lock()
	r.agyIn = agyIn
	r.agyMu.Unlock()
	br := bufio.NewReaderSize(hostIn, 1<<20)
	for {
		line, err := br.ReadBytes('\n')
		if len(line) > 0 && !r.passToAgy(r.conv.translateIDs(line, true)) {
			return
		}
		if err != nil {
			return
		}
	}
}

// passToAgy hands agy a line of the host's, unless the relay answers it itself. false: agy's input is gone for good.
func (r *Relay) passToAgy(line []byte) bool {
	r.noteHostLine(line)     // what the danger reflection needs to know (fork_reflection.go)
	r.noteHostForInbox(line) // the host's prompts, cancels and answers (inbox_steer.go)
	if r.interceptHostAnswer(line) || r.interceptHostLine(line) || r.interceptReflectionAsk(line) {
		return true
	}
	var f rpcFrame
	if json.Unmarshal(bytes.TrimSpace(line), &f) == nil {
		if r.interceptCompact(&f) || r.interceptRollback(&f) {
			return true
		}
		if f.Method != "" && len(f.ID) > 0 {
			if err := r.reviveAgy(); err != nil {
				r.inbox.stopTurns()
				r.replyHost(f.ID, nil, &acp.RPCError{Code: acp.CodeInternalError, Message: err.Error()})
				return true
			}
			r.noteHostRequest(&f)
		}
	}
	// A relay that starts agy itself answers what agy did not get when it notices that agy is gone.
	return r.writeAgy(line) == nil || r.startAgy != nil
}

// interceptHostLine answers one host line itself when it is a `_vantaloom/tasks/*` request.
func (r *Relay) interceptHostLine(line []byte) bool {
	if !bytes.Contains(line, []byte(`"_vantaloom/tasks/`)) {
		return false
	}
	var req struct {
		ID     json.RawMessage `json:"id"`
		Method string          `json:"method"`
		Params json.RawMessage `json:"params"`
	}
	if json.Unmarshal(bytes.TrimSpace(line), &req) != nil || len(req.ID) == 0 {
		return false
	}
	result, rpcErr, ok := r.answerTasks(req.Method, req.Params)
	if !ok {
		return false
	}
	reply := map[string]any{"jsonrpc": "2.0", "id": req.ID}
	if rpcErr != nil {
		reply["error"] = rpcErr
	} else {
		reply["result"] = result
	}
	raw, err := json.Marshal(reply)
	if err != nil {
		return false
	}
	r.write(append(raw, '\n'))
	return true
}
