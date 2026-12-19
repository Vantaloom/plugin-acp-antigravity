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
	if r.agyPID <= 0 {
		return nil, &acp.RPCError{Code: acp.CodeInternalError, Message: "不知道 agy 的进程，结束不了它的后台命令"}, true
	}
	below, err := proc.Descendants(r.agyPID)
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
