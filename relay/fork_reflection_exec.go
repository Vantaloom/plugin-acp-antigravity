package relay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	"vantaloom.dev/sdk/go/acp"
)

// writeAgy sends one line to agy (the host's lines and the relay's own requests share agy's stdin).
func (r *Relay) writeAgy(line []byte) error {
	r.agyMu.Lock()
	defer r.agyMu.Unlock()
	if r.agyIn == nil {
		return errors.New("agy's input is not connected")
	}
	_, err := r.agyIn.Write(line)
	return err
}

func (r *Relay) answerAgy(id json.RawMessage, result any, rpcErr *acp.RPCError) {
	reply := map[string]any{"jsonrpc": "2.0", "id": id}
	if rpcErr != nil {
		reply["error"] = rpcErr
	} else {
		reply["result"] = result
	}
	raw, err := json.Marshal(reply)
	if err == nil {
		_ = r.writeAgy(append(raw, '\n'))
	}
}

func (r *Relay) notifyAgy(method string, params any) {
	raw, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "method": method, "params": params})
	if err == nil {
		_ = r.writeAgy(append(raw, '\n'))
	}
}

// callAgy sends the relay's own request to agy and waits for its answer.
func (r *Relay) callAgy(ctx context.Context, method string, params any, out any) error {
	rep, err := r.callAgyReply(ctx, method, params)
	if err != nil {
		return err
	}
	if out != nil && len(rep.result) > 0 {
		return json.Unmarshal(rep.result, out)
	}
	return nil
}

// callAgyReply is callAgy returning agy's whole answer (its result and where it came on agy's output).
func (r *Relay) callAgyReply(ctx context.Context, method string, params any) (injectedReply, error) {
	return r.callAgyThen(ctx, method, params, nil)
}

// callAgyThen is callAgyReply with something to do before agy's next line is read: what agy sends about a session it
// just opened comes right behind the answer.
func (r *Relay) callAgyThen(ctx context.Context, method string, params any, then func(injectedReply)) (injectedReply, error) {
	id := fmt.Sprintf("%s%d", relayIDPrefix, r.refl.seq.Add(1))
	ch := make(chan injectedReply, 1)
	forget := func() {
		r.refl.mu.Lock()
		delete(r.refl.injected, `"`+id+`"`)
		r.refl.mu.Unlock()
	}
	r.refl.mu.Lock()
	r.refl.injected[`"`+id+`"`] = injectedCall{ch: ch, then: then}
	r.refl.mu.Unlock()
	raw, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": id, "method": method, "params": params})
	if err != nil {
		forget()
		return injectedReply{}, err
	}
	if err := r.writeAgy(append(raw, '\n')); err != nil {
		forget()
		return injectedReply{}, err
	}
	select {
	case rep := <-ch:
		if rep.err != nil {
			return rep, fmt.Errorf("agy %s: %s", method, rep.err.Message)
		}
		return rep, nil
	case <-ctx.Done():
		forget()
		return injectedReply{}, ctx.Err()
	}
}

// reflect answers one `_vantaloom/danger_reflection/ask`.
func (r *Relay) reflect(ctx context.Context, p acp.DangerReflectionParams) acp.DangerReflectionResult {
	st := &r.refl
	toolCallID := strings.TrimSpace(p.ToolCallID)
	ready := false
	st.mu.Lock()
	canFork, canClose := st.forkCap, st.closeCap
	st.mu.Unlock()
	info := r.conv.get(p.SessionID)
	if canFork && info != nil {
		ready = r.awaitCall(ctx, p.SessionID, toolCallID)
	}
	st.mu.Lock()
	busy := st.busy[p.SessionID]
	if ready && !busy {
		st.busy[p.SessionID] = true
	}
	st.mu.Unlock()
	switch {
	case !canFork:
		return acp.DangerReflectionResult{Unsupported: "这个 agy 没有声明 session/fork"}
	case info == nil:
		return acp.DangerReflectionResult{Unsupported: "unknown session"}
	case !ready:
		return acp.DangerReflectionResult{Unsupported: notOpenReason(toolCallID)}
	case busy:
		return acp.DangerReflectionResult{Error: "这个会话里已有一次反思在进行"}
	}
	defer func() {
		st.mu.Lock()
		delete(st.busy, p.SessionID)
		st.mu.Unlock()
	}()
	mode := safeForkMode(info.modes)
	if mode == "" {
		return acp.DangerReflectionResult{Unsupported: "agy 没有只读或逐项询问的模式，分叉里的编辑会直接生效"}
	}
	timeout := time.Duration(p.TimeoutMs) * time.Millisecond
	if timeout <= 0 {
		timeout = forkReflectWait
	}
	rctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	var forkID string
	var fc *forkCollector
	if _, err := r.callAgyThen(rctx, acp.MethodSessionFork, info.openParams(p.SessionID), func(rep injectedReply) {
		if forkID = repliedSession(rep); forkID != "" {
			fc = r.collectFork(forkID)
		}
	}); err != nil || forkID == "" {
		return failure(ctx, rctx, timeout, "fork the conversation in agy", err)
	}
	defer r.discardFork(forkID, canClose)

	if err := r.callAgy(rctx, acp.MethodSessionSetMode, map[string]any{"sessionId": forkID, "modeId": mode}, nil); err != nil {
		return failure(ctx, rctx, timeout, "switch the fork to "+mode, err)
	}
	type promptDone struct {
		res acp.SessionPromptResult
		err error
	}
	done := make(chan promptDone, 1)
	go func() {
		var res acp.SessionPromptResult
		err := r.callAgy(context.Background(), acp.MethodSessionPrompt, map[string]any{
			"sessionId": forkID, "prompt": []acp.ContentBlock{acp.TextBlock(p.Question)},
		}, &res)
		done <- promptDone{res, err}
	}()
	var pd promptDone
	select {
	case pd = <-done:
	case <-fc.stop:
		r.notifyAgy(acp.MethodSessionCancel, map[string]any{"sessionId": forkID})
		select {
		case pd = <-done:
		case <-time.After(forkCleanupTimeout):
		}
	case <-rctx.Done():
		r.notifyAgy(acp.MethodSessionCancel, map[string]any{"sessionId": forkID})
		return failure(ctx, rctx, timeout, "", rctx.Err())
	}
	fc.mu.Lock()
	out := acp.DangerReflectionResult{Text: fc.text.String(), ToolCalls: fc.toolCalls}
	fc.mu.Unlock()
	if pd.err != nil && out.Text == "" && len(out.ToolCalls) == 0 {
		out.Error = "agy: " + pd.err.Error()
	}
	if u := pd.res.Usage; u != nil {
		uu := *u
		out.Usage = &uu
	}
	return out
}

func failure(ctx, rctx context.Context, timeout time.Duration, what string, err error) acp.DangerReflectionResult {
	switch {
	case ctx.Err() != nil:
		return acp.DangerReflectionResult{Error: "运行被停止"}
	case errors.Is(rctx.Err(), context.DeadlineExceeded):
		return acp.DangerReflectionResult{Error: fmt.Sprintf("反思超时（%d 秒）", int(timeout.Seconds()))}
	case err == nil:
		return acp.DangerReflectionResult{Error: what + ": agy returned no session"}
	}
	return acp.DangerReflectionResult{Error: what + ": " + err.Error()}
}

// collectFork keeps what the fork says from the host.
func (r *Relay) collectFork(forkID string) *forkCollector {
	fc := &forkCollector{toolSeen: map[string]bool{}, stop: make(chan struct{})}
	r.refl.mu.Lock()
	r.refl.forks[forkID] = fc
	r.refl.mu.Unlock()
	return fc
}

// discardFork stops tracking the fork, closes it in agy when agy offers that, and deletes its files.
func (r *Relay) discardFork(forkID string, canClose bool) {
	if canClose {
		ctx, cancel := context.WithTimeout(context.Background(), forkCleanupTimeout)
		if err := r.callAgy(ctx, "session/close", map[string]any{"sessionId": forkID}, nil); err != nil {
			log.Printf("[acp-antigravity] close the reflection fork %s: %v", forkID, err)
		}
		cancel()
	}
	r.refl.mu.Lock()
	delete(r.refl.forks, forkID)
	r.refl.mu.Unlock()
	if left := removeForkFiles(r.roots, forkID); len(left) > 0 {
		r.refl.mu.Lock()
		r.refl.leftovers = append(r.refl.leftovers, left...)
		r.refl.mu.Unlock()
	}
}

// removeForkFiles deletes a fork's conversation files under each brain root's Antigravity folder — brain/<id>/ and
// conversations/<id>.db with its -wal / -shm — and returns the paths agy still holds open. Only entries named after the
// fork's own id (a UUID agy made) are touched.
func removeForkFiles(brainRoots []string, forkID string) []string {
	if len(strings.TrimSpace(forkID)) < 32 || strings.ContainsAny(forkID, `/\.`) {
		return nil
	}
	var left []string
	for _, root := range brainRoots {
		candidates := []string{filepath.Join(root, forkID)}
		convDir := filepath.Join(filepath.Dir(root), "conversations")
		if entries, err := os.ReadDir(convDir); err == nil {
			for _, e := range entries {
				if strings.HasPrefix(e.Name(), forkID) {
					candidates = append(candidates, filepath.Join(convDir, e.Name()))
				}
			}
		}
		for _, c := range candidates {
			if _, err := os.Lstat(c); err != nil {
				continue
			}
			if err := os.RemoveAll(c); err != nil {
				left = append(left, c)
			}
		}
	}
	return left
}

// removeLeftovers deletes the fork files agy held while it ran (called once agy has exited).
func (r *Relay) removeLeftovers() {
	r.refl.mu.Lock()
	left := r.refl.leftovers
	r.refl.leftovers = nil
	r.refl.mu.Unlock()
	for _, p := range left {
		if err := os.RemoveAll(p); err != nil {
			log.Printf("[acp-antigravity] delete the reflection fork file %s: %v", p, err)
		}
	}
}

// answerReflection serves the host's `_vantaloom/danger_reflection/ask` (in its own goroutine: it takes a while).
func (r *Relay) answerReflection(id json.RawMessage, params json.RawMessage) {
	var p acp.DangerReflectionParams
	reply := map[string]any{"jsonrpc": "2.0", "id": id}
	if err := json.Unmarshal(params, &p); err != nil {
		reply["error"] = &acp.RPCError{Code: acp.CodeInvalidParams, Message: err.Error()}
	} else {
		ctx, cancel := context.WithCancel(context.Background())
		r.refl.mu.Lock()
		r.refl.cancels[p.SessionID] = cancel
		r.refl.mu.Unlock()
		reply["result"] = r.reflect(ctx, p)
		r.refl.mu.Lock()
		delete(r.refl.cancels, p.SessionID)
		r.refl.mu.Unlock()
		cancel()
	}
	raw, err := json.Marshal(reply)
	if err == nil {
		r.write(append(raw, '\n'))
	}
}

// replyHost answers a request of the host's that agy does not get.
func (r *Relay) replyHost(id json.RawMessage, result any, rpcErr *acp.RPCError) {
	reply := map[string]any{"jsonrpc": "2.0", "id": id}
	if rpcErr != nil {
		reply["error"] = rpcErr
	} else {
		reply["result"] = result
	}
	if raw, err := json.Marshal(reply); err == nil {
		r.write(append(raw, '\n'))
	}
}
