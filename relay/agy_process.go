package relay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"slices"
	"time"

	"vantaloom.dev/sdk/go/acp"
	"vantaloom.dev/sdk/go/proc"
)

// agy's process. When agy exits while the host still talks to it (it crashed, or someone ended it), the relay stays:
// what ran is answered with the reason, and the host's next request starts agy again on the same sessions
// (session/resume, which agy has since 1.6). An agy without it takes the relay down with it as before, and the host
// starts over from its own history.

const (
	reviveTimeout         = time.Minute
	methodSessionSetModel = "session/set_model"
)

type agyProcess struct {
	in   io.WriteCloser
	out  io.Reader
	pid  int
	wait func() error
	kill func()
}

// startProcess runs agy with pipes for the relay.
func startProcess(ctx context.Context, opts Options, env ...string) (*agyProcess, error) {
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	mp, err := proc.Start(ctx, proc.Spec{
		Path:   opts.AgyPath,
		Args:   opts.Args,
		Env:    append(os.Environ(), env...),
		Stdin:  inR,
		Stdout: outW,
		Stderr: os.Stderr,
	})
	if err != nil {
		return nil, err
	}
	go func() {
		<-mp.Done()
		_ = outW.Close()
		_ = inR.Close() // a write to a dead agy fails instead of waiting for a reader
	}()
	return &agyProcess{in: inW, out: outR, pid: mp.PID(), wait: mp.Wait, kill: func() {
		if err := proc.KillProcessTree(mp.PID()); err != nil {
			log.Printf("[acp-antigravity] end agy: %v", err)
		}
	}}, nil
}

// hostRequest is a request of the host agy has not answered.
type hostRequest struct {
	method    string
	sessionID string
}

// run serves the host until it closes its side, or agy is gone for good.
func (r *Relay) run(ctx context.Context, hostIn io.Reader) error {
	p, err := r.startAgy(ctx)
	if err != nil {
		return err
	}
	r.useProcess(p)
	hostGone := make(chan struct{})
	go func() {
		r.PumpHost(hostIn, p.in)
		close(hostGone)
		r.closeAgyInput()
	}()
	for {
		pctx, cancel := context.WithCancel(ctx)
		r.Pump(pctx, p.out)
		cancel()
		err := p.wait()
		r.removeLeftovers()
		select {
		case <-hostGone:
			return err
		case <-ctx.Done():
			return err
		default:
		}
		if !r.lost(err) {
			return err
		}
		select {
		case next := <-r.revived:
			if next == nil {
				return errors.New("agy could not be started again")
			}
			p = next
		case <-hostGone:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (r *Relay) useProcess(p *agyProcess) {
	r.agyMu.Lock()
	defer r.agyMu.Unlock()
	r.agyIn, r.agyPID, r.agy = p.in, p.pid, p
}

func (r *Relay) closeAgyInput() {
	r.agyMu.Lock()
	p := r.agy
	r.agyMu.Unlock()
	if p != nil {
		_ = p.in.Close()
	}
}

func (r *Relay) processID() int {
	r.agyMu.Lock()
	defer r.agyMu.Unlock()
	return r.agyPID
}

// lost: agy exited by itself. false: it cannot take its sessions up again.
func (r *Relay) lost(exit error) bool {
	reason := "agy 退出了"
	if exit != nil {
		reason += "（" + exit.Error() + "）"
	}
	r.refl.mu.Lock()
	can := r.refl.resumeCap
	r.refl.mu.Unlock()
	open := r.conv.all()
	if !can || len(open) == 0 {
		return false
	}
	log.Printf("[acp-antigravity] %s; the next request starts it again", reason)
	r.agyMu.Lock()
	r.down = true
	r.agyMu.Unlock()
	for _, c := range open {
		agyID := c.session()
		r.catchUp(c)
		r.finishSubagents(agyID, true)
		r.stopLostTasks(agyID)
		r.refl.endCalls(agyID)
	}
	gone := &acp.RPCError{Code: acp.CodeInternalError, Message: reason + "，这一轮没有做完；接着发消息会回到原来的会话"}
	r.refl.mu.Lock()
	waiting := r.refl.injected
	r.refl.injected = map[string]injectedCall{}
	r.refl.mu.Unlock()
	r.inbox.stopTurns()
	for _, call := range waiting {
		call.ch <- injectedReply{err: gone}
	}
	r.inflightMu.Lock()
	unanswered := r.inflight
	r.inflight = map[string]hostRequest{}
	r.inflightMu.Unlock()
	for id := range unanswered {
		r.replyHost(json.RawMessage(id), nil, gone)
	}
	return true
}

func (r *Relay) isDown() bool {
	r.agyMu.Lock()
	defer r.agyMu.Unlock()
	return r.down
}

// reviveAgy starts agy again if it exited, on the sessions it had.
func (r *Relay) reviveAgy() error {
	r.reviveMu.Lock()
	defer r.reviveMu.Unlock()
	r.endOutdated()
	if !r.isDown() {
		return nil
	}
	p, err := r.startAgy(context.Background())
	if err != nil {
		r.revived <- nil
		return fmt.Errorf("agy 重新启动失败：%w", err)
	}
	r.useProcess(p)
	r.agyMu.Lock()
	r.down = false
	r.agyMu.Unlock()
	r.revived <- p
	ctx, cancel := context.WithTimeout(context.Background(), reviveTimeout)
	defer cancel()
	if err := r.takeUpSessions(ctx); err != nil {
		p.kill() // without its sessions this agy is of no use: the host starts over
		r.revived <- nil
		return fmt.Errorf("agy 重新启动后接不上原来的会话：%w", err)
	}
	return nil
}

func (r *Relay) takeUpSessions(ctx context.Context) error {
	if err := r.callAgy(ctx, acp.MethodInitialize, r.initParams, nil); err != nil {
		return err
	}
	for _, c := range r.conv.all() {
		c.mu.Lock()
		agyID, settings := c.agyID, slices.Clone(c.settings)
		c.mu.Unlock()
		if err := r.callAgy(ctx, acp.MethodSessionResume, c.openParams(agyID), nil); err != nil {
			return err
		}
		for _, s := range settings {
			params := map[string]any{}
			if err := json.Unmarshal(s.params, &params); err != nil {
				return err
			}
			params["sessionId"] = agyID
			if err := r.callAgy(ctx, s.method, params, nil); err != nil {
				return err
			}
		}
	}
	return nil
}

// noteHostRequest follows a request of the host that goes to agy: its answer, a round's beginning, what it sets.
func (r *Relay) noteHostRequest(f *rpcFrame) {
	if f.Method == "" || len(f.ID) == 0 {
		return
	}
	sessionID := paramSessionID(f.Params)
	r.inflightMu.Lock()
	r.inflight[idKey(f.ID)] = hostRequest{method: f.Method, sessionID: sessionID}
	r.inflightMu.Unlock()
	if f.Method == acp.MethodInitialize {
		r.initParams = f.Params
		return
	}
	c := r.conv.get(sessionID)
	if c == nil {
		return
	}
	switch f.Method {
	case acp.MethodSessionPrompt:
		var p struct {
			Meta struct {
				RoundID string `json:"roundId"`
			} `json:"_meta"`
		}
		_ = json.Unmarshal(f.Params, &p)
		r.catchUp(c)
		c.beginRound(p.Meta.RoundID)
		go r.readWhileQuiet(c, idKey(f.ID))
	case acp.MethodSessionSetMode, acp.MethodSessionSetConfig, methodSessionSetModel:
		c.noteSetting(f.Method, f.Params)
	}
}

func (r *Relay) promptRuns(sessionID string) bool {
	r.inflightMu.Lock()
	defer r.inflightMu.Unlock()
	for _, q := range r.inflight {
		if q.method == acp.MethodSessionPrompt && q.sessionID == sessionID {
			return true
		}
	}
	return false
}

// noteReply: agy answers a request of the host. The end of a turn brings what agy wrote about it only in its
// transcripts, so that the host has it before the turn is over.
func (r *Relay) noteReply(line []byte) {
	r.inflightMu.Lock()
	open := len(r.inflight)
	r.inflightMu.Unlock()
	if open == 0 {
		return
	}
	var f rpcFrame
	if json.Unmarshal(line, &f) != nil || f.Method != "" || len(f.ID) == 0 {
		return
	}
	r.inflightMu.Lock()
	q, ok := r.inflight[idKey(f.ID)]
	delete(r.inflight, idKey(f.ID))
	r.inflightMu.Unlock()
	if !ok || q.method != acp.MethodSessionPrompt {
		return
	}
	c := r.conv.get(q.sessionID)
	if c == nil {
		return
	}
	var res struct {
		StopReason string `json:"stopReason"`
	}
	_ = json.Unmarshal(f.Result, &res)
	cancelled := res.StopReason == "cancelled"
	r.catchUp(c)
	r.learnLimit(c)
	r.finishSubagents(q.sessionID, cancelled)
	if cancelled {
		r.stopLostTasks(q.sessionID)
	}
	r.refl.endCalls(q.sessionID)
}
