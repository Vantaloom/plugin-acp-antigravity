// Package transcript implements external session listing, import, and export for
// Google Antigravity (`agy` / Antigravity IDE) brain transcripts (`~/.gemini/antigravity-cli/brain/<id>`
// and `~/.gemini/antigravity/brain/<id>` `.system_generated/logs/transcript.jsonl`).
package transcript

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	acphostv1 "vantaloom.dev/proto/gen/vantaloom/plugins/acp_host/v1"
	"vantaloom.dev/sdk/go/fsutil"
)

var (
	userRequestRe = regexp.MustCompile(`(?s)<USER_REQUEST>\s*(.*?)\s*</USER_REQUEST>`)
	cmdWorkDirRe  = regexp.MustCompile(`(?m)^Command Working Directory:\s*(.+?)\s*$`)
	activeWsRe    = regexp.MustCompile(`(?m)^Active Workspaces:\s*\r?\n-\s*(.+?)\s*$`)
)

// DefaultBrainRoots returns local Antigravity CLI and IDE brain directories.
func DefaultBrainRoots() []string {
	home, err := os.UserHomeDir()
	if err != nil || strings.TrimSpace(home) == "" {
		return nil
	}
	return DefaultBrainRootsUnder(home)
}

// DefaultBrainRootsUnder: the Antigravity CLI and IDE brain directories of this home directory.
func DefaultBrainRootsUnder(home string) []string {
	return []string{
		filepath.Join(home, ".gemini", "antigravity-cli", "brain"),
		filepath.Join(home, ".gemini", "antigravity", "brain"),
	}
}

func resolveLogFile(brainConvDir string) string {
	full := filepath.Join(brainConvDir, ".system_generated", "logs", "transcript_full.jsonl")
	if st, err := os.Stat(full); err == nil && !st.IsDir() && st.Size() > 0 {
		return full
	}
	compact := filepath.Join(brainConvDir, ".system_generated", "logs", "transcript.jsonl")
	if st, err := os.Stat(compact); err == nil && !st.IsDir() && st.Size() > 0 {
		return compact
	}
	return ""
}

func extractUserPrompt(raw string) string {
	if m := userRequestRe.FindStringSubmatch(raw); len(m) >= 2 {
		return strings.TrimSpace(m[1])
	}
	return strings.TrimSpace(raw)
}

func extractWorkspaceCwdFromContent(raw string) string {
	if m := cmdWorkDirRe.FindStringSubmatch(raw); len(m) >= 2 {
		if v := strings.TrimSpace(m[1]); v != "" {
			return v
		}
	}
	if m := activeWsRe.FindStringSubmatch(raw); len(m) >= 2 {
		if v := strings.TrimSpace(m[1]); v != "" {
			return v
		}
	}
	return ""
}

func SameWorkspacePathForOS(goos, a, b string) bool {
	return fsutil.SameWorkspacePathForOS(goos, a, b)
}

// LogRow is one step of an agy transcript.jsonl.
type LogRow struct {
	StepIndex int    `json:"step_index"`
	Source    string `json:"source"`
	Type      string `json:"type"`
	Status    string `json:"status"`
	Cwd       string `json:"cwd"`
	CreatedAt string `json:"created_at"`
	Model     string `json:"model"`
	Thinking  string `json:"thinking"`
	Content   string `json:"content"`
	Error     string `json:"error"`
	// What the model was sent and gave back for this step, as the endpoint measured it (input without the cached part).
	InputTokens     uint64 `json:"input_tokens"`
	CacheReadTokens uint64 `json:"cache_read_tokens"`
	OutputTokens    uint64 `json:"output_tokens"`
	// TruncatedFields: the fields this file only has in part; transcript_full.jsonl next to it has the whole row.
	TruncatedFields []string `json:"truncated_fields"`
	// Media: images the user attached (USER_INPUT) or a tool returned; only whether there are any is read.
	Media     json.RawMessage `json:"media"`
	ToolCalls []struct {
		Name string         `json:"name"`
		Args map[string]any `json:"args"`
	} `json:"tool_calls"`
}

// DecodeToolArgs: agy writes each tool argument value JSON-encoded ("CommandLine": "\"echo hi\"", "Wait": "3000");
// this gives the values themselves. A value that is not JSON stays as written.
func DecodeToolArgs(args map[string]any) map[string]any {
	out := make(map[string]any, len(args))
	for k, v := range args {
		if s, ok := v.(string); ok {
			var dec any
			if json.Unmarshal([]byte(s), &dec) == nil {
				out[k] = dec
				continue
			}
		}
		out[k] = v
	}
	return out
}

// ExportAntigravityTranscript writes canonical Vantaloom rounds (preserving user, thought, tool, and assistant items)
// into an Antigravity-compatible `transcript.jsonl`.
func ExportAntigravityTranscript(destPath, sessionID, cwd string, rounds []*acphostv1.CanonicalRound) (string, uint64, error) {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		sid = fmt.Sprintf("vtl-%d", time.Now().Unix())
	}
	outPath := strings.TrimSpace(destPath)
	if outPath == "" {
		roots := DefaultBrainRoots()
		if len(roots) == 0 {
			return "", 0, fmt.Errorf("cannot resolve Antigravity brain root directory for export")
		}
		outPath = filepath.Join(roots[0], sid, ".system_generated", "logs", "transcript.jsonl")
	}
	if err := os.MkdirAll(filepath.Dir(outPath), 0o755); err != nil {
		return "", 0, err
	}

	var buf bytes.Buffer
	step := 0
	cleanCwd := strings.TrimSpace(cwd)
	if cleanCwd != "" {
		raw, err := json.Marshal(map[string]any{
			"step_index": step,
			"source":     "SYSTEM",
			"type":       "SYSTEM_MESSAGE",
			"status":     "DONE",
			"cwd":        cleanCwd,
			"created_at": time.Now().UTC().Format(time.RFC3339),
			"content":    "<user_information>\nCommand Working Directory: " + cleanCwd + "\n</user_information>",
		})
		if err != nil {
			return "", 0, err
		}
		buf.Write(raw)
		buf.WriteByte('\n')
	}

	for _, r := range rounds {
		ts := time.UnixMilli(r.GetStartedAtUnixMs()).UTC().Format(time.RFC3339)
		if r.GetStartedAtUnixMs() <= 0 {
			ts = time.Now().UTC().Format(time.RFC3339)
		}
		for _, it := range r.GetItems() {
			switch it.GetKind() {
			case "user":
				step++
				row := map[string]any{
					"step_index": step,
					"source":     "USER_EXPLICIT",
					"type":       "USER_INPUT",
					"status":     "DONE",
					"created_at": ts,
					"content":    "<USER_REQUEST>\n" + it.GetText() + "\n</USER_REQUEST>",
				}
				if cleanCwd != "" {
					row["cwd"] = cleanCwd
				}
				raw, err := json.Marshal(row)
				if err != nil {
					return "", 0, err
				}
				buf.Write(raw)
				buf.WriteByte('\n')

			case "thought":
				if strings.TrimSpace(it.GetText()) == "" {
					continue
				}
				step++
				raw, err := json.Marshal(map[string]any{
					"step_index": step,
					"source":     "MODEL",
					"type":       "PLANNER_RESPONSE",
					"status":     "DONE",
					"created_at": ts,
					"model":      r.GetSourceModelId(),
					"thinking":   it.GetText(),
				})
				if err != nil {
					return "", 0, err
				}
				buf.Write(raw)
				buf.WriteByte('\n')

			case "tool":
				step++
				toolName := strings.TrimSpace(it.GetToolName())
				if toolName == "" {
					toolName = "tool"
				}
				argsMap := map[string]any{}
				if rawArgs := strings.TrimSpace(it.GetArgumentsJson()); rawArgs != "" {
					if json.Unmarshal([]byte(rawArgs), &argsMap) != nil || argsMap == nil {
						argsMap = map[string]any{"raw": rawArgs}
					}
				}
				callRaw, err := json.Marshal(map[string]any{
					"step_index": step,
					"source":     "MODEL",
					"type":       "PLANNER_RESPONSE",
					"status":     "DONE",
					"created_at": ts,
					"model":      r.GetSourceModelId(),
					"tool_calls": []map[string]any{
						{
							"name": toolName,
							"args": argsMap,
						},
					},
				})
				if err != nil {
					return "", 0, err
				}
				buf.Write(callRaw)
				buf.WriteByte('\n')

				step++
				resRaw, err := json.Marshal(map[string]any{
					"step_index": step,
					"source":     "TOOL",
					"type":       "GENERIC",
					"status":     "DONE",
					"created_at": ts,
					"content":    it.GetOutputText(),
				})
				if err != nil {
					return "", 0, err
				}
				buf.Write(resRaw)
				buf.WriteByte('\n')

			case "assistant":
				step++
				raw, err := json.Marshal(map[string]any{
					"step_index": step,
					"source":     "MODEL",
					"type":       "PLANNER_RESPONSE",
					"status":     "DONE",
					"created_at": ts,
					"model":      r.GetSourceModelId(),
					"content":    it.GetText(),
				})
				if err != nil {
					return "", 0, err
				}
				buf.Write(raw)
				buf.WriteByte('\n')
			}
		}
	}

	if err := fsutil.AtomicWriteFile(outPath, buf.Bytes(), false); err != nil {
		return "", 0, err
	}
	return outPath, uint64(buf.Len()), nil
}
