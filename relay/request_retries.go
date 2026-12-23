package relay

import (
	"regexp"
	"strconv"
	"strings"
	"time"

	"vantaloom.dev/plugins/acp-antigravity/transcript"
)

// When a model request fails agy tries again, with longer and longer waits that add up to minutes, and tells the
// client nothing until it gives up. Its transcript has an ERROR_MESSAGE step for every failed attempt, at once: the
// relay shows them as the host shows any agent's retries.

const quietBeforeReading = time.Second

var (
	failedAttemptRe = regexp.MustCompile(`(?s)^API error \(attempt (\d+)\): (.*)$`)
	httpCodeRe      = regexp.MustCompile(`\(code (\d{3})\)`)
)

// retryUpdate is the host's update for a failed attempt, nil for another error.
func retryUpdate(row transcript.LogRow) map[string]any {
	m := failedAttemptRe.FindStringSubmatch(strings.TrimSpace(row.Error))
	if m == nil {
		return nil
	}
	attempt, _ := strconv.Atoi(m[1])
	meta := map[string]any{"attempt": attempt}
	if code := httpCodeRe.FindStringSubmatch(m[2]); code != nil {
		meta["httpStatus"], _ = strconv.Atoi(code[1])
	}
	return map[string]any{
		"sessionUpdate": "api_retry",
		"content":       map[string]any{"type": "text", "text": m[2]},
		"_meta":         meta,
	}
}

// readWhileQuiet reads the transcript while agy works on a prompt and says nothing: only then can a step in it not be
// ahead of what agy already sent.
func (r *Relay) readWhileQuiet(c *conversation, promptID string) {
	for range time.Tick(quietBeforeReading) {
		r.inflightMu.Lock()
		_, running := r.inflight[promptID]
		r.inflightMu.Unlock()
		if !running {
			return
		}
		if time.Since(time.UnixMilli(r.lastLine.Load())) >= quietBeforeReading {
			r.catchUp(c)
		}
	}
}
