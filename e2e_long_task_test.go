package main

import (
	"strings"
	"testing"
	"time"

	"vantaloom.dev/sdk/go/acp"
)

func (e *agyTest) summariesOf(us []map[string]any) []string {
	e.t.Helper()
	var out []string
	for _, u := range us {
		s, _ := meta(u)["summary"].(string)
		out = append(out, s)
	}
	return out
}

// A long task agy compacts by itself several times: every compaction reaches the host with its summary, and a retry
// afterwards starts from exactly the context there was — also when what goes is the long task itself.
func TestE2ELongTaskAndRollback(t *testing.T) {
	for name, official := range map[string]bool{"own folder": false, "the user's folder": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := startAgy(t, agyConfig{compactAt: 50000, official: official})
			e.model.summary = "go on " + strings.Repeat("with every remaining part ", 200) + "END-OF-SUMMARY"
			e.round("r1", "first question ALPHA")
			e.model.script(e.reads(12)...)
			e.round("r2", "read every part BETA")
			e.round("r3", "short question GAMMA")
			before := e.model.last(t)

			done := e.all(compactions)
			if len(done) < 2 || len(done) != newestSummary(before) {
				t.Fatalf("%d compactions reported, the model wrote %d summaries\n%s", len(done), newestSummary(before), e.dump())
			}
			for i, s := range e.summariesOf(done) {
				if !strings.Contains(s, summaryMark) || !strings.Contains(s, "END-OF-SUMMARY") || !strings.Contains(s, "BETA") || strings.Contains(s, "transcript") {
					t.Fatalf("compaction %d has the summary %q", i+1, s)
				}
				pre, _ := meta(done[i])["preTokens"].(float64)
				t.Logf("compaction %d at %.0f tokens, %d characters of summary", i+1, pre, len(s))
				if meta(done[i])["trigger"] != "auto" || pre < 30000 {
					t.Fatalf("compaction %d: %v", i+1, done[i])
				}
			}
			// The size of a summary request is not the context's.
			var used float64
			for _, u := range e.all(func(u map[string]any) bool { return u["sessionUpdate"] == "usage_update" || compactions(u) }) {
				if compactions(u) {
					used = 0
				} else if n, _ := u["used"].(float64); used == 0 && n > 40000 {
					t.Fatalf("right after a compaction the context is given as %.0f", n)
				} else {
					used = n
				}
			}

			if !e.rollback("r3", "r1", "r2") {
				t.Fatal("agy did not go back to before r3")
			}
			e.round("r3b", "short question GAMMA")
			sameContext(t, "retry after the compactions", before, e.model.last(t))
			if !e.rollback("r2", "r1") {
				t.Fatal("agy did not go back to before r2")
			}
			e.round("r2b", "short question DELTA")
			got := requestText(e.model.last(t))
			if !strings.Contains(got, "ALPHA") || strings.Contains(got, "BETA") || strings.Contains(got, summaryMark) {
				t.Fatalf("going back to before the long task: %s", clip(got, 2000))
			}
			t.Logf("before the long task: %d tokens", len(got)/4)
			if e.rollback("r1") {
				t.Fatal("before the first round there is nothing agy can go back to")
			}
			dirs := e.all(func(u map[string]any) bool { return u["sessionUpdate"] == acp.UpdateNativeDirs })
			if len(dirs) != 2 {
				t.Fatalf("the host was told %d times where agy keeps the conversation", len(dirs))
			}
			dir, _ := meta(dirs[1])["dirs"].([]any)[0].(map[string]any)
			if readOnly, _ := dir["readOnly"].(bool); readOnly != official {
				t.Fatalf("the conversation's folder: %v", dir)
			}
		})
	}
}

// A failed or stopped round can be taken back like any other, and what the user said into a running round belongs to it.
func TestE2EFailedRoundRollback(t *testing.T) {
	t.Parallel()
	e := startAgy(t, agyConfig{})
	e.round("r1", "first question ALPHA")

	e.model.script(append(e.reads(1), fakeReply{status: 400})...)
	_, _ = e.prompt("r2", "work BETA")
	e.round("r3", "go on GAMMA")
	if got := requestText(e.model.last(t)); !strings.Contains(got, "BETA") || !strings.Contains(got, "file 1 line 5") {
		t.Fatal("going on after the failure lost what the failed round did")
	}
	if !e.rollback("r2", "r1") {
		t.Fatal("no way back to before the failed round")
	}
	e.round("r2b", "work again DELTA")
	if got := requestText(e.model.last(t)); !strings.Contains(got, "ALPHA") || strings.Contains(got, "BETA") || strings.Contains(got, "GAMMA") {
		t.Fatal("the failed round is still there after going back")
	}

	// Stopped in the middle of an answer.
	hold := make(chan struct{})
	defer close(hold)
	n := e.model.count()
	e.model.script(fakeReply{hold: hold})
	stopped := make(chan acp.SessionPromptResult, 1)
	go func() { res, _ := e.prompt("r4", "work EPSILON"); stopped <- res }()
	e.waitRequests(n + 1)
	_ = e.peer.Notify(acp.MethodSessionCancel, acp.SessionCancelParams{SessionID: e.session})
	if res := <-stopped; res.StopReason != "cancelled" {
		t.Fatalf("the stopped round ended as %q", res.StopReason)
	}
	if !e.rollback("r4", "r1", "r2b") {
		t.Fatal("no way back to before the stopped round")
	}

	// The user speaks into a round: the whole round goes, not only what came after it.
	e.model.script(e.reads(2)...)
	e.mu.Lock()
	e.inbox = []string{"INTERJECTION"}
	e.mu.Unlock()
	e.round("r5", "long work ZETA")
	if got := requestText(e.model.last(t)); !strings.Contains(got, "INTERJECTION") || strings.Contains(got, "EPSILON") {
		t.Fatalf("round r5: %s", clip(got, 3000))
	}
	if !e.rollback("r5", "r1", "r2b") {
		t.Fatal("no way back to before r5")
	}
	e.round("r5b", "last THETA")
	got := requestText(e.model.last(t))
	if strings.Contains(got, "ZETA") || strings.Contains(got, "INTERJECTION") || !strings.Contains(got, "DELTA") {
		t.Fatalf("a round with a message sent into it did not go as a whole: %s", clip(got, 3000))
	}
}

// The user's /compact runs in agy: the conversation stays in its session, the summary reaches the host, and what came
// before it can still be gone back to.
func TestE2ECompactCommand(t *testing.T) {
	t.Parallel()
	e := startAgy(t, agyConfig{})
	e.round("r1", "first question ALPHA")
	e.model.script(e.reads(3)...)
	e.round("r2", "read the parts BETA")
	full := e.model.last(t)
	for i, instructions := range []string{"", "keep the file names"} {
		n := e.model.count()
		var res acp.SessionCompactResult
		e.must(acp.MethodSessionCompact, acp.SessionCompactParams{SessionID: e.session, Instructions: instructions}, &res)
		done := e.all(compactions)
		if !res.Compacted || len(done) != i+1 || !strings.Contains(e.summariesOf(done)[i], summaryMark) || meta(done[i])["trigger"] != "manual" {
			t.Fatalf("compact %q: %+v\n%s", instructions, res, e.dump())
		}
		e.model.mu.Lock()
		asked := requestText(e.model.requests[n])
		e.model.mu.Unlock()
		if !strings.Contains(asked, instructions) {
			t.Fatal("the summary was asked for without the user's instructions")
		}
		e.round([]string{"r3", "r4"}[i], "question GAMMA")
		small := e.model.last(t)
		t.Logf("%d tokens before, %d after", requestTokens(full), requestTokens(small))
		if newestSummary(small) != i+1 || requestTokens(small) > requestTokens(full)/2 {
			t.Fatalf("after compact %q: %d tokens (was %d)", instructions, requestTokens(small), requestTokens(full))
		}
	}
	// Rounds as the host counts them: each /compact is one it never told agy about.
	if !e.rollback("r3", "r1", "r2", "compact-1") {
		t.Fatal("no way back to right after the first /compact")
	}
	e.round("r3b", "question GAMMA")
	if got := e.model.last(t); newestSummary(got) != 1 {
		t.Fatalf("right after the first /compact the context has summary %d", newestSummary(got))
	}
	if !e.rollback("compact-1", "r1", "r2") {
		t.Fatal("no way back to before the first /compact")
	}
	e.round("r3c", "question GAMMA")
	if got := e.model.last(t); newestSummary(got) != 0 || !strings.Contains(requestText(got), "file 3 line 5") {
		t.Fatal("before the /compact the conversation was whole")
	}

	e.model.fail(&fakeReply{status: 400})
	err := e.request(acp.MethodSessionCompact, acp.SessionCompactParams{SessionID: e.session}, nil)
	if err == nil || !strings.Contains(err.Error(), "scripted failure") {
		t.Fatalf("a /compact the model refused reads %v", err)
	}
	e.model.fail(nil)
	e.round("r5", "question DELTA")
}

// agy dies (a crash, a kill) in a round: the round ends with the reason, and the next prompt starts agy again on the
// same session.
func TestE2EGoesOnAfterAgyDied(t *testing.T) {
	t.Parallel()
	e := startAgy(t, agyConfig{compactAt: 50000})
	e.must(acp.MethodSessionSetMode, acp.SessionSetModeParams{SessionID: e.session, ModeID: "accept-edits"}, nil)
	e.model.script(e.reads(8)...)
	e.round("r1", "read every part ALPHA")
	e.round("r2", "question BETA")
	before := e.model.last(t)

	hold := make(chan struct{})
	defer close(hold)
	n := e.model.count()
	e.model.script(fakeReply{hold: hold})
	failed := make(chan error, 1)
	go func() { _, err := e.prompt("r3", "question GAMMA"); failed <- err }()
	e.waitRequests(n + 1)
	e.killAgy()
	if err := <-failed; err == nil || !strings.Contains(err.Error(), "agy 退出了") {
		t.Fatalf("the round agy died in ended with %v", err)
	}
	e.model.script(call("write_file", map[string]any{"Path": e.work + "/made.txt", "Content": "x"}))
	e.round("r4", "question DELTA")
	got := e.model.last(t)
	t.Logf("%d tokens before agy died, %d after", requestTokens(before), requestTokens(got))
	if text := requestText(got); !strings.Contains(text, "BETA") || !strings.Contains(text, "GAMMA") || newestSummary(got) != newestSummary(before) ||
		requestTokens(got) > requestTokens(before)*11/10 {
		t.Fatalf("after the restart: %d tokens (was %d), summary %d (was %d)", requestTokens(got), requestTokens(before), newestSummary(got), newestSummary(before))
	}
	if len(e.asked) != 0 {
		t.Fatal("the mode was lost with the process: agy asked before an edit")
	}
	e.killAgy() // between two rounds
	time.Sleep(500 * time.Millisecond)
	if !e.rollback("r3", "r1", "r2") {
		t.Fatal("no way back after the restart")
	}
	e.round("r3b", "question BETA")
	sameContext(t, "back to before agy died", before, e.model.last(t))
}
