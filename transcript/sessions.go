package transcript

// The user's own Antigravity conversations for 「导入已有会话」(L45), read only: one brain folder per conversation,
// `<brain>/<id>/.system_generated/logs/transcript_full.jsonl` (or `transcript.jsonl`). A sub-agent's work is a brain
// folder too, but its transcript has no USER_INPUT step (its "user" is the calling agent): not listed.

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	acphostv1 "vantaloom.dev/proto/gen/vantaloom/plugins/acp_host/v1"
	"vantaloom.dev/sdk/go/acp/adapterkit"
)

// maxLineBytes bounds one transcript step; a longer one fails the read with the file named.
const maxLineBytes = 64 << 20

// cwdScanRows: how many leading steps are searched for the working folder (it is stated in the opening steps if at all).
const cwdScanRows = 64

// SessionFiles lists each brain folder's transcript under the roots (the first root wins for an id seen twice).
func SessionFiles(roots []string) ([]adapterkit.SessionFile, error) {
	var out []adapterkit.SessionFile
	seen := map[string]bool{}
	for _, root := range roots {
		entries, err := os.ReadDir(root)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, err
		}
		for _, ent := range entries {
			id := strings.TrimSpace(ent.Name())
			if !ent.IsDir() || id == "" || seen[id] {
				continue
			}
			logPath := resolveLogFile(filepath.Join(root, id))
			if logPath == "" {
				continue
			}
			sf, ok, err := adapterkit.StatSessionFile(logPath)
			if err != nil {
				return nil, err
			}
			if ok {
				seen[id] = true
				out = append(out, sf)
			}
		}
	}
	return out, nil
}

// conversationID is the brain folder of a transcript path.
func conversationID(logPath string) string {
	return filepath.Base(filepath.Dir(filepath.Dir(filepath.Dir(logPath))))
}

// PeekTranscript reads a conversation's list row (title = its first user request). It reads the compact transcript when
// there is one (same steps, shorter tool output).
func PeekTranscript(logPath string) (adapterkit.SessionPeek, error) {
	path := logPath
	if strings.EqualFold(filepath.Base(logPath), "transcript_full.jsonl") {
		compact := filepath.Join(filepath.Dir(logPath), "transcript.jsonl")
		if st, err := os.Stat(compact); err == nil && !st.IsDir() && st.Size() > 0 {
			path = compact
		}
	}
	f, err := os.Open(path)
	if err != nil {
		return adapterkit.SessionPeek{}, err
	}
	defer f.Close()
	peek := adapterkit.SessionPeek{ID: conversationID(logPath), Hidden: true}
	br := bufio.NewReaderSize(f, 128<<10)
	for rows := 0; ; rows++ {
		line, rErr := br.ReadBytes('\n')
		if peek.Cwd == "" && rows < cwdScanRows {
			peek.Cwd = rowCwd(line)
		}
		if peek.Hidden && bytes.Contains(line, []byte(`"USER_INPUT"`)) {
			var r LogRow
			if json.Unmarshal(bytes.TrimSpace(line), &r) == nil && r.Type == "USER_INPUT" {
				if prompt := extractUserPrompt(r.Content); prompt != "" {
					peek.Title = adapterkit.ShortTitle(prompt, 80)
					peek.Hidden = false
				}
			}
		}
		if !peek.Hidden && (peek.Cwd != "" || rows >= cwdScanRows) {
			break
		}
		if rErr == io.EOF {
			break
		}
		if rErr != nil {
			return adapterkit.SessionPeek{}, rErr
		}
	}
	return peek, nil
}

func rowCwd(line []byte) string {
	var r LogRow
	if json.Unmarshal(bytes.TrimSpace(line), &r) != nil {
		return ""
	}
	if v := strings.TrimSpace(r.Cwd); v != "" {
		return v
	}
	return extractWorkspaceCwdFromContent(r.Content)
}

// FindAntigravitySessionByID locates a conversation's transcript by its brain folder id.
func FindAntigravitySessionByID(roots []string, sessionID string) (string, error) {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return "", errors.New("session id is required")
	}
	for _, root := range roots {
		if p := resolveLogFile(filepath.Join(root, sid)); p != "" {
			return p, nil
		}
	}
	return "", fmt.Errorf("antigravity session %q not found", sid)
}

// ImportAntigravityTranscript reads a conversation into canonical rounds: every USER_INPUT starts a round; the planner's
// thinking, tool calls and replies follow; each tool call is paired, in order, with the GENERIC step that carries its
// result (a step in ERROR marks the call failed). Checkpoints, error banners and system steps are not part of the
// conversation; a line that is not JSON is skipped. The file is only read.
func ImportAntigravityTranscript(srcPath string) (title string, cwd string, rounds []*acphostv1.CanonicalRound, err error) {
	f, err := os.Open(srcPath)
	if err != nil {
		return "", "", nil, err
	}
	defer f.Close()

	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 1<<20), maxLineBytes)
	var (
		cur     *acphostv1.CanonicalRound
		pending []*acphostv1.CanonicalTurnItem
		rowIdx  int
	)
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		rowIdx++
		var row LogRow
		if json.Unmarshal(line, &row) != nil {
			continue
		}
		if cwd == "" && rowIdx <= cwdScanRows {
			if v := strings.TrimSpace(row.Cwd); v != "" {
				cwd = v
			} else if v := extractWorkspaceCwdFromContent(row.Content); v != "" {
				cwd = v
			}
		}
		at := rowTime(row.CreatedAt)
		switch row.Type {
		case "USER_INPUT":
			prompt := extractUserPrompt(row.Content)
			if prompt == "" {
				continue
			}
			if title == "" {
				title = adapterkit.ShortTitle(prompt, 80)
			}
			if hasMedia(row.Media) {
				prompt += "\n[image]"
			}
			cur = &acphostv1.CanonicalRound{
				RoundId:         fmt.Sprintf("agy-r-%d", len(rounds)+1),
				StartedAtUnixMs: at,
				EndedAtUnixMs:   at,
				SourceRuntimeId: "antigravity",
				SourceTrackMode: acphostv1.AgentTrackMode_AGENT_TRACK_MODE_OFFICIAL_SUBSCRIPTION,
				Items:           []*acphostv1.CanonicalTurnItem{{Kind: "user", Text: prompt, AtUnixMs: at}},
			}
			rounds = append(rounds, cur)
			pending = nil

		case "PLANNER_RESPONSE":
			if cur == nil {
				continue
			}
			if at > cur.EndedAtUnixMs {
				cur.EndedAtUnixMs = at
			}
			if row.Model != "" && cur.SourceModelId == "" {
				cur.SourceModelId = row.Model
			}
			if th := strings.TrimSpace(row.Thinking); th != "" {
				cur.Items = append(cur.Items, &acphostv1.CanonicalTurnItem{Kind: "thought", Text: th, AtUnixMs: at})
			}
			for idx, tc := range row.ToolCalls {
				name, args := tc.Name, DecodeToolArgs(tc.Args)
				if tool, toolArgs, ok := MCPCall(args); ok && name == MCPCallTool {
					name, args = tool, toolArgs
				}
				argsJSON, mErr := json.Marshal(args)
				if mErr != nil {
					argsJSON = []byte("{}")
				}
				item := &acphostv1.CanonicalTurnItem{
					Kind:          "tool",
					CallId:        fmt.Sprintf("agy-tc-%d-%d", row.StepIndex, idx),
					ToolName:      name,
					ArgumentsJson: string(argsJSON),
					AtUnixMs:      at,
				}
				cur.Items = append(cur.Items, item)
				pending = append(pending, item)
			}
			if reply := strings.TrimSpace(row.Content); reply != "" {
				cur.Items = append(cur.Items, &acphostv1.CanonicalTurnItem{Kind: "assistant", Text: reply, AtUnixMs: at})
			}

		case "GENERIC":
			if cur == nil || len(pending) == 0 {
				continue
			}
			item := pending[0]
			pending = pending[1:]
			item.OutputText = row.Content
			if item.OutputText == "" && row.Error != "" {
				item.OutputText = row.Error
			}
			item.IsError = row.Status == "ERROR"
			if at > 0 && item.GetAtUnixMs() > 0 && at >= item.GetAtUnixMs() {
				item.DurationMs = uint64(at - item.GetAtUnixMs())
			}
			if at > cur.EndedAtUnixMs {
				cur.EndedAtUnixMs = at
			}
		}
	}
	if err := sc.Err(); err != nil {
		if errors.Is(err, bufio.ErrTooLong) {
			return "", "", nil, fmt.Errorf("%s has a step longer than %d MB", srcPath, maxLineBytes>>20)
		}
		return "", "", nil, fmt.Errorf("read %s: %w", srcPath, err)
	}
	if len(rounds) == 0 {
		return "", "", nil, fmt.Errorf("%s has no user messages to import", srcPath)
	}
	return title, cwd, rounds, nil
}

// rowTime reads a step's created_at; 0 = none or unreadable.
func rowTime(s string) int64 {
	t, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(s))
	if err != nil {
		return 0
	}
	return t.UnixMilli()
}

func hasMedia(raw json.RawMessage) bool {
	var items []json.RawMessage
	return json.Unmarshal(raw, &items) == nil && len(items) > 0
}
