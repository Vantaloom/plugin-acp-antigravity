package relay

import (
	"fmt"
	"time"

	"vantaloom.dev/sdk/go/acp"
	"vantaloom.dev/sdk/go/proc"
)

// Stopping one of agy's background commands (H8): agy offers no way to do it from outside (its model has
// manage_task kill), so the relay ends the command's process in agy's own tree — the topmost process below agy whose
// command line carries the command (the shell agy ran it in) and everything below that. The command is marked
// stopped at once; agy records its end in the transcript when it notices.

func (r *Relay) stopTask(p acp.AgentTasksStopParams) (any, *acp.RPCError, bool) {
	r.tasksMu.Lock()
	tr, err := r.sessionTasks(p.SessionID)
	var command string
	running := false
	if err == nil {
		if t := tr.tasks[p.TaskID]; t != nil {
			command, running = t.info.Command, t.info.Running
		}
	}
	r.tasksMu.Unlock()
	if err != nil {
		return nil, &acp.RPCError{Code: acp.CodeInternalError, Message: "read agy's transcript: " + err.Error()}, true
	}
	if !running {
		return acp.AgentTasksStopResult{Stopped: false}, nil, true // already over
	}
	pid := r.processID()
	if pid <= 0 {
		return nil, &acp.RPCError{Code: acp.CodeInternalError, Message: "不知道 agy 的进程，结束不了它的后台命令"}, true
	}
	below, err := proc.Descendants(pid)
	if err != nil {
		return nil, &acp.RPCError{Code: acp.CodeInternalError, Message: "列不出 agy 的进程：" + err.Error()}, true
	}
	target := topmostRunning(below, command)
	if target == 0 {
		return nil, &acp.RPCError{Code: acp.CodeResourceNotFound, Message: fmt.Sprintf("在 agy 的进程里找不到这条命令（%s），它可能已经结束", p.TaskID)}, true
	}
	if err := proc.KillProcessTree(target); err != nil {
		return nil, &acp.RPCError{Code: acp.CodeInternalError, Message: "结束不了这条命令：" + err.Error()}, true
	}
	r.tasksMu.Lock()
	tr.end(p.TaskID, "stopped", time.Now().UnixMilli())
	r.tasksMu.Unlock()
	return acp.AgentTasksStopResult{Stopped: true}, nil, true
}

// stopLostTasks marks the background commands that ended with the turn the user stopped, or with agy itself: agy ends
// them (its model is told so) and writes no end for them into the transcript.
func (r *Relay) stopLostTasks(sessionID string) {
	pid := r.processID()
	go func() {
		for try := 0; try < 10; try++ {
			if r.markLostTasks(sessionID, pid) == 0 {
				return
			}
			time.Sleep(500 * time.Millisecond) // being ended
		}
	}()
}

// markLostTasks returns how many of the session's commands still run.
func (r *Relay) markLostTasks(sessionID string, pid int) int {
	r.tasksMu.Lock()
	defer r.tasksMu.Unlock()
	tr, err := r.sessionTasks(sessionID)
	if err != nil {
		return 0
	}
	var below []proc.ProcessInfo
	listed, running := false, 0
	for _, t := range tr.tasks {
		if !t.info.Running {
			continue
		}
		if !listed {
			if below, err = proc.Descendants(pid); err != nil {
				return 0 // not known: they stay as agy last told
			}
			listed = true
		}
		if topmostRunning(below, t.info.Command) != 0 {
			running++
			continue
		}
		tr.end(t.info.ID, "stopped", time.Now().UnixMilli())
	}
	return running
}

// topmostRunning: the process running this command whose parent does not run it too (the shell, not what it started).
func topmostRunning(below []proc.ProcessInfo, command string) int {
	runs := map[int]bool{}
	for _, p := range below {
		if proc.CommandLineRuns(p.CommandLine, command) {
			runs[p.PID] = true
		}
	}
	for _, p := range below { // parents come before their children
		if runs[p.PID] && !runs[p.ParentPID] {
			return p.PID
		}
	}
	return 0
}
