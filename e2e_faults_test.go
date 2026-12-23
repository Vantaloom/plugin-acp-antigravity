package main

import (
	"slices"
	"strings"
	"testing"
	"time"

	"vantaloom.dev/sdk/go/acp"
)

func (e *agyTest) reply() string {
	var b strings.Builder
	for _, u := range e.all(func(u map[string]any) bool { return u["sessionUpdate"] == "agent_message_chunk" }) {
		c, _ := u["content"].(map[string]any)
		s, _ := c["text"].(string)
		b.WriteString(s)
	}
	return b.String()
}

func retried(status int) func(map[string]any) bool {
	return func(u map[string]any) bool {
		return u["sessionUpdate"] == "api_retry" && meta(u)["httpStatus"] == float64(status)
	}
}

// A model service that stays away: agy goes on trying for minutes. The user sees each attempt while it does, and can
// stop it.
func TestE2EShowsRetriesWhileTheServiceIsAway(t *testing.T) {
	t.Parallel()
	e := startAgy(t, agyConfig{})
	e.round("r1", "ALPHA")
	e.model.fail(&fakeReply{status: 503})
	stopped := make(chan acp.SessionPromptResult, 1)
	go func() { res, _ := e.prompt("r2", "BETA"); stopped <- res }()
	last := e.wait("the second attempt", func(u map[string]any) bool { return retried(503)(u) && meta(u)["attempt"] == float64(2) })
	if c, _ := last["content"].(map[string]any); !strings.Contains(c["text"].(string), "scripted failure 503") {
		t.Errorf("the retry reads %v", last)
	}
	_ = e.peer.Notify(acp.MethodSessionCancel, acp.SessionCancelParams{SessionID: e.session})
	if res := <-stopped; res.StopReason != "cancelled" {
		t.Errorf("stopped as %q", res.StopReason)
	}
	e.model.fail(nil)
	if !e.rollback("r2", "r1") {
		t.Fatal("no way back to before the round without an answer")
	}
	e.round("r2b", "GAMMA")
	if got := requestText(e.model.last(t)); !strings.Contains(got, "ALPHA") || strings.Contains(got, "BETA") {
		t.Fatalf("after going back: %s", clip(got, 1500))
	}
}

// What a model service does wrong in the middle of a round: agy retries what can be retried, says what went wrong
// otherwise, and the next round goes on from the work already done either way.
func TestE2EModelServiceFaults(t *testing.T) {
	gatewayCut := fakeReply{text: "half an answer", broken: "stream_interrupted: upstream SSE stream disconnected mid-output: unexpected EOF"}
	for name, c := range map[string]struct {
		faults []fakeReply
		want   string // what the user reads; "" = the round comes through
	}{
		"cut once":           {faults: []fakeReply{{text: "half an answer", cut: true}}},
		"429 once":           {faults: []fakeReply{{status: 429}}},
		"gateway cut":        {faults: slices.Repeat([]fakeReply{gatewayCut}, 2)},
		"always gateway cut": {faults: slices.Repeat([]fakeReply{gatewayCut}, 12), want: "回复没有收完"},
		"503 twice":          {faults: []fakeReply{{status: 503}, {status: 503}}},
		"empty answer":       {faults: []fakeReply{{}}},
		"always 529":         {faults: slices.Repeat([]fakeReply{{status: 529}}, 60), want: "scripted failure 529"},
		"400":                {faults: []fakeReply{{status: 400}}, want: "scripted failure 400"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := startAgy(t, agyConfig{compactAt: 50000})
			e.round("r0", "first question OMEGA")
			steps := e.reads(4)
			e.model.script(append(append(steps[:3:3], c.faults...), steps[3])...)
			start := time.Now()
			res, err := e.prompt("r1", "read every part ALPHA")
			_, failure, failed := strings.Cut(e.reply(), "⚠ ")
			t.Logf("%s %v %q after %d requests, %.1fs", res.StopReason, err, clip(failure, 300), e.model.count(), time.Since(start).Seconds())
			if failed != (c.want != "") || !strings.Contains(e.reply(), c.want) {
				t.Fatalf("want %q\n%s", c.want, e.dump())
			}
			for _, f := range c.faults {
				if (f.status == 429 || f.status == 503) && len(e.all(retried(f.status))) == 0 {
					t.Errorf("nothing said that agy tries again after %d\n%s", f.status, e.dump())
				}
			}
			if c.want == "" && !strings.Contains(requestText(e.model.last(t)), "file 4 line 5") {
				t.Errorf("the round ended before its work was done\n%s", e.dump())
			}
			e.model.script()
			e.round("r2", "go on BETA")
			got := requestText(e.model.last(t))
			if !strings.Contains(got, "BETA") || !(strings.Contains(got, "ALPHA") && strings.Contains(got, "file 3 line 5") || strings.Contains(got, summaryMark)) {
				t.Fatalf("the work before the fault is gone: %s", clip(got, 1500))
			}
			if !e.rollback("r1", "r0") {
				t.Fatal("no way back to before the round")
			}
			e.round("r1b", "GAMMA instead")
			if got := requestText(e.model.last(t)); !strings.Contains(got, "OMEGA") || !strings.Contains(got, "GAMMA") || strings.Contains(got, "ALPHA") {
				t.Fatalf("after taking the round back: %s", clip(got, 1500))
			}
		})
	}
}

// A model that takes less than agy was told: the round that runs into it says so, the next message goes on with the
// work done so far, and from then on agy compacts in time.
func TestE2EWindowSmallerThanAgyKnows(t *testing.T) {
	t.Run("direct", func(t *testing.T) { t.Parallel(); runsIntoTheWindow(t, agyConfig{window: 60000}) })
	t.Run("gateway", func(t *testing.T) { t.Parallel(); runsIntoTheWindow(t, agyConfig{window: 60000, listSource: true}) })
}

func runsIntoTheWindow(t *testing.T, cfg agyConfig) {
	e := startAgy(t, cfg)
	e.model.script(e.reads(16)...)
	if _, err := e.prompt("r1", "read every part ALPHA"); err != nil {
		t.Fatal(err)
	}
	if got := e.reply(); !strings.Contains(got, "maximum context length is 60000") || !strings.Contains(got, "再发一条消息") {
		t.Fatalf("the round that ran into the limit reads %s", clip(got, 1500))
	}
	before := e.model.count()
	e.round("r2", "go on BETA")
	folds := e.all(func(u map[string]any) bool {
		return u["sessionUpdate"] == "context_compaction" && u["status"] == "completed"
	})
	if len(folds) == 0 {
		t.Fatalf("no compaction after the limit was known\n%s", e.dump())
	}
	for _, f := range folds {
		if s, _ := meta(f)["summary"].(string); !strings.Contains(s, summaryMark) {
			t.Errorf("a compaction without its summary: %v", f)
		}
	}
	e.round("r3", "and then GAMMA")
	e.model.mu.Lock()
	defer e.model.mu.Unlock()
	largest := 0
	for _, req := range e.model.requests[before:] {
		largest = max(largest, requestTokens(req))
	}
	t.Logf("%d compactions; the largest of %d requests after the limit was known: %d tokens", len(folds), len(e.model.requests)-before, largest)
	if last := requestText(e.model.requests[len(e.model.requests)-1]); !strings.Contains(last, "GAMMA") || !strings.Contains(last, summaryMark) {
		t.Fatalf("the last request: %s", clip(last, 1500))
	}
	if largest > 60000 {
		t.Fatalf("a request of %d tokens went out", largest)
	}
}
