package relay

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCompactionSummary(t *testing.T) {
	const head = "# Resuming from a compaction\n\nYou are continuing work, summary below:\n\nThis summary was generated at 2026-12-23T17:29:15+08:00.\n\n"
	const tail = "\n\n# Conversation Logs\nStart with the compact transcript:\n- `<appDataDir>/brain/x/transcript.jsonl`"
	for name, c := range map[string]struct{ in, want string }{
		"summary and requests": {
			head + "# User Requests\n1. fix it\n\n<analysis>thinking</analysis>\n<summary>\nStep 3 is next.\n</summary>" + tail,
			"Step 3 is next.\n\n# User Requests\n1. fix it"},
		"a second compaction": {
			head + "# User Requests\n1. fix it\n\n# Previous Session Summary:\n<summary>\nStep 4 is next.\n</summary>" + tail,
			"Step 4 is next.\n\n# User Requests\n1. fix it"},
		"no tags":      {head + "# User Requests\n1. fix it\n\nStep 3 is next." + tail, "# User Requests\n1. fix it\n\nStep 3 is next."},
		"another form": {"Step 3 is next.", "Step 3 is next."},
	} {
		if got := compactionSummary(c.in); got != c.want {
			t.Errorf("%s: %q, want %q", name, got, c.want)
		}
	}
}

func (h *reflHarness) writeTranscript(name string, rows ...map[string]any) {
	h.t.Helper()
	path := filepath.Join(h.root, mainConv, ".system_generated", "logs", name)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		h.t.Fatal(err)
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		h.t.Fatal(err)
	}
	defer f.Close()
	for _, row := range rows {
		raw, _ := json.Marshal(row)
		_, _ = f.Write(append(raw, '\n'))
	}
}

func (h *reflHarness) fromAgyUpdate(update map[string]any) {
	h.fromAgy(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{"sessionId": mainConv, "update": update}})
}

// The compaction goes out before what agy does after it, with the whole summary when the transcript shortens it; the
// size of the summary request is not reported as the context's.
func TestCompactionComesInItsPlace(t *testing.T) {
	h := newReflHarness(t)
	h.setup(true, []string{"default"})
	h.fromAgyUpdate(map[string]any{"sessionUpdate": "usage_update", "used": 90000})
	h.hostReads()
	long := strings.Repeat("s", 9000)
	h.writeTranscript("transcript_full.jsonl", map[string]any{"step_index": 4, "type": "CHECKPOINT", "content": "<summary>" + long + "</summary>"})
	h.writeTranscript("transcript.jsonl", map[string]any{"step_index": 4, "type": "CHECKPOINT", "content": "<summary>ss", "truncated_fields": []string{"content"},
		"input_tokens": 60000, "cache_read_tokens": 32000, "output_tokens": 500})
	h.fromAgyUpdate(map[string]any{"sessionUpdate": "usage_update", "used": 92500})
	h.fromAgyUpdate(map[string]any{"sessionUpdate": "agent_message_chunk", "messageId": "step-5", "content": map[string]any{"type": "text", "text": "going on"}})
	h.fromAgyUpdate(map[string]any{"sessionUpdate": "usage_update", "used": 9000})
	var got []string
	for range 4 {
		update := h.hostReads()["params"].(map[string]any)["update"].(map[string]any)
		line := update["sessionUpdate"].(string)
		if status, _ := update["status"].(string); status == "completed" {
			m := update["_meta"].(map[string]any)
			if m["summary"] != long || m["trigger"] != "auto" || m["preTokens"] != float64(90000) {
				t.Errorf("the compaction reads %.300v", m)
			}
			line += " completed"
		}
		if used, ok := update["used"].(float64); ok && used != 9000 {
			t.Errorf("a context of %.0f after the compaction", used)
		}
		got = append(got, line)
	}
	if want := "context_compaction,context_compaction completed,agent_message_chunk,usage_update"; strings.Join(got, ",") != want {
		t.Fatalf("the host got %v", got)
	}
}
