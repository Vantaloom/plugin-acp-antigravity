package relay

import (
	"path/filepath"
	"slices"
	"strings"

	"vantaloom.dev/plugins/acp-antigravity/transcript"
)

// Where agy keeps its files, as agy resolves its two folder flags (checked 2026-12-17 on agy 1.5.28: `agy acp --help`,
// the strings in the binary, and an initialize-only run in an empty temp home):
//
//   - `--gemini-dir` (default `.gemini`): "If absolute path, will set directly. If relative path, will be resolved
//     relative to HomeDir."
//   - `--app-data-dir` (default `antigravity-cli`): "Path where application data is stored, relative to GeminiDir";
//     a rooted one is refused ("invalid --app_data_dir %q: must not be rooted"). The app data folder holds a
//     conversation's files: brain/<id>/, conversations/<id>.db*, conversation_summaries.db, log/.
//
// So `--gemini-dir .vantaloom-agy/<t>/.gemini --app-data-dir .vantaloom-agy/<t>/app` (the launch before 12-17) put the
// files in ~/.vantaloom-agy/<t>/.gemini/.vantaloom-agy/<t>/app — the home-relative path a second time under the gemini
// folder.

// AppDataDirName is agy's own app data folder name under its gemini folder (the CLI's default).
const AppDataDirName = "antigravity-cli"

// DataDirs: agy's gemini folder and app data folder for a launch with these arguments.
func DataDirs(home string, args []string) (geminiDir, appDataDir string) {
	gemini := flagValue(args, "--gemini-dir", "--gemini_dir")
	switch {
	case gemini == "":
		geminiDir = filepath.Join(home, ".gemini")
	case filepath.IsAbs(gemini):
		geminiDir = filepath.Clean(gemini)
	default:
		geminiDir = filepath.Join(home, gemini)
	}
	appData := flagValue(args, "--app-data-dir", "--app_data_dir")
	if appData == "" {
		appData = AppDataDirName
	}
	return geminiDir, filepath.Join(geminiDir, appData)
}

// BrainRoots: where agy keeps conversations for a launch with these arguments — its app data folder's brain/; for a
// launch on the user's own gemini folder (official subscription) also the Antigravity IDE's. A launch with its own
// gemini folder (direct / gateway: an isolated home) never looks into the user's ~/.gemini.
func BrainRoots(home string, args []string) []string {
	_, appData := DataDirs(home, args)
	roots := []string{filepath.Join(appData, "brain")}
	if flagValue(args, "--gemini-dir", "--gemini_dir") == "" {
		for _, r := range transcript.DefaultBrainRootsUnder(home) {
			if !slices.Contains(roots, r) {
				roots = append(roots, r)
			}
		}
	}
	return roots
}

// flagValue: the value of the first of these flags in args (`--flag value` or `--flag=value`), "" when absent.
func flagValue(args []string, names ...string) string {
	for i, a := range args {
		for _, n := range names {
			if a == n && i+1 < len(args) {
				return strings.TrimSpace(args[i+1])
			}
			if v, ok := strings.CutPrefix(a, n+"="); ok {
				return strings.TrimSpace(v)
			}
		}
	}
	return ""
}
