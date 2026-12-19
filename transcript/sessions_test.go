package transcript

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeBrain(t *testing.T, root, id, name string, lines ...string) string {
	t.Helper()
	p := filepath.Join(root, id, ".system_generated", "logs", name)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(strings.Join(lines, "\n")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

// Synthetic steps in the shape Antigravity writes (no content from a real conversation).
var userConversation = []string{
	`{"step_index":0,"source":"SYSTEM","type":"SYSTEM_MESSAGE","status":"DONE","created_at":"2026-12-01T10:00:00Z","content":"<user_information>\nCommand Working Directory: /work/agy\n</user_information>"}`,
	`{"step_index":1,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","created_at":"2026-12-01T10:00:01Z","content":"<USER_REQUEST>\nrename the helper\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\nThe current local time is: now\n</ADDITIONAL_METADATA>","media":[{"mime":"image/png"}]}`,
	`{"step_index":2,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","created_at":"2026-12-01T10:00:02Z","model":"gemini-x","thinking":"find it first","tool_calls":[{"name":"read_file","args":{"path":"\"a.go\""}},{"name":"run_command","args":{"CommandLine":"\"go vet\""}}]}`,
	`{"step_index":3,"source":"MODEL","type":"GENERIC","status":"DONE","created_at":"2026-12-01T10:00:03Z","content":"package a"}`,
	`not json at all`,
	`{"step_index":4,"source":"MODEL","type":"GENERIC","status":"ERROR","created_at":"2026-12-01T10:00:07Z","content":"","error":"exit status 1"}`,
	`{"step_index":5,"source":"SYSTEM","type":"CHECKPOINT","status":"DONE","created_at":"2026-12-01T10:00:08Z","content":"checkpoint summary"}`,
	`{"step_index":6,"source":"SYSTEM","type":"ERROR_MESSAGE","status":"DONE","created_at":"2026-12-01T10:00:08Z","error":"quota"}`,
	`{"step_index":7,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","created_at":"2026-12-01T10:00:09Z","model":"gemini-x","content":"Renamed."}`,
}

var subagentTranscript = []string{
	`{"step_index":0,"source":"SYSTEM","type":"SYSTEM_MESSAGE","status":"DONE","created_at":"2026-12-01T10:00:00Z","content":"<SYSTEM_MESSAGE>you are a sub-agent</SYSTEM_MESSAGE>"}`,
	`{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","created_at":"2026-12-01T10:00:01Z","content":"working"}`,
}

func TestListShowsOnlyConversationsWithAUser(t *testing.T) {
	root := t.TempDir()
	full := writeBrain(t, root, "conv-1", "transcript_full.jsonl", userConversation...)
	writeBrain(t, root, "conv-1", "transcript.jsonl", userConversation...)
	sub := writeBrain(t, root, "sub-1", "transcript.jsonl", subagentTranscript...)
	if err := os.MkdirAll(filepath.Join(root, "no-logs"), 0o755); err != nil {
		t.Fatal(err)
	}
	files, err := SessionFiles([]string{root, filepath.Join(root, "missing-root")})
	if err != nil || len(files) != 2 {
		t.Fatalf("files %+v %v", files, err)
	}
	peek, err := PeekTranscript(full)
	if err != nil || peek.Hidden || peek.ID != "conv-1" || peek.Title != "rename the helper" || peek.Cwd != "/work/agy" {
		t.Fatalf("peek %+v %v", peek, err)
	}
	subPeek, err := PeekTranscript(sub)
	if err != nil || !subPeek.Hidden {
		t.Fatalf("a sub-agent transcript is hidden: %+v %v", subPeek, err)
	}
	if got, err := FindAntigravitySessionByID([]string{root}, "conv-1"); err != nil || got != full {
		t.Fatalf("find %s %v (transcript_full first)", got, err)
	}
}

func TestImportPairsResultsAndMarksFailures(t *testing.T) {
	root := t.TempDir()
	full := writeBrain(t, root, "conv-1", "transcript_full.jsonl", userConversation...)
	title, cwd, rounds, err := ImportAntigravityTranscript(full)
	if err != nil {
		t.Fatal(err)
	}
	if title != "rename the helper" || cwd != "/work/agy" || len(rounds) != 1 {
		t.Fatalf("title %q cwd %q rounds %d", title, cwd, len(rounds))
	}
	items := rounds[0].GetItems()
	var kinds []string
	for _, it := range items {
		kinds = append(kinds, it.GetKind())
	}
	if strings.Join(kinds, ",") != "user,thought,tool,tool,assistant" {
		t.Fatalf("kinds %v", kinds)
	}
	if items[0].GetText() != "rename the helper\n[image]" {
		t.Fatalf("prompt %q", items[0].GetText())
	}
	read, cmd := items[2], items[3]
	if read.GetOutputText() != "package a" || read.GetIsError() || read.GetDurationMs() != 1000 || read.GetArgumentsJson() != `{"path":"a.go"}` {
		t.Fatalf("read %+v", read)
	}
	if cmd.GetOutputText() != "exit status 1" || !cmd.GetIsError() || cmd.GetDurationMs() != 5000 {
		t.Fatalf("command %+v", cmd)
	}
	if rounds[0].GetSourceModelId() != "gemini-x" || rounds[0].GetEndedAtUnixMs() <= rounds[0].GetStartedAtUnixMs() {
		t.Fatalf("round %+v", rounds[0])
	}
	sub := writeBrain(t, root, "sub-1", "transcript.jsonl", subagentTranscript...)
	if _, _, _, err := ImportAntigravityTranscript(sub); err == nil || !strings.Contains(err.Error(), "no user messages") {
		t.Fatalf("a transcript without a user fails clearly: %v", err)
	}
}
