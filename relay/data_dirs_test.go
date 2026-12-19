package relay

import (
	"path/filepath"
	"slices"
	"testing"
)

// agy's folders resolve the way agy resolves its flags: --gemini-dir against the home folder, --app-data-dir against
// the gemini folder (default antigravity-cli) — on a Windows-style and on a POSIX home.
func TestDataDirsFollowAgysFlags(t *testing.T) {
	for _, home := range []string{`C:\Users\someone`, "/home/someone"} {
		t.Run(home, func(t *testing.T) {
			isolated := []string{"acp", "--stdio", "--gemini-dir", ".vantaloom-agy/sess-1/.gemini", "--app-data-dir", "antigravity-cli"}
			gemini, app := DataDirs(home, isolated)
			wantGemini := filepath.Join(home, ".vantaloom-agy/sess-1/.gemini")
			if gemini != wantGemini || app != filepath.Join(wantGemini, "antigravity-cli") {
				t.Fatalf("isolated: gemini %q app %q", gemini, app)
			}
			if roots := BrainRoots(home, isolated); !slices.Equal(roots, []string{filepath.Join(wantGemini, "antigravity-cli", "brain")}) {
				t.Fatalf("an isolated launch never looks into the user's ~/.gemini: %v", roots)
			}
			// Without --app-data-dir agy uses its own name under the gemini folder too.
			if _, app := DataDirs(home, isolated[:4]); app != filepath.Join(wantGemini, AppDataDirName) {
				t.Fatalf("default app data: %q", app)
			}
			// The launch before 12-17: a home-relative app data path lands under the gemini folder a second time
			// (what the real machine showed: …\.gemini\.vantaloom-agy\sess-…\app).
			if _, app := DataDirs(home, []string{"--gemini-dir", ".vantaloom-agy/t/.gemini", "--app-data-dir", ".vantaloom-agy/t/app"}); app !=
				filepath.Join(home, ".vantaloom-agy/t/.gemini", ".vantaloom-agy/t/app") {
				t.Fatalf("agy's resolution of a relative app data path: %q", app)
			}
			// Official subscription: the user's own gemini folder, CLI and IDE brains.
			official := BrainRoots(home, []string{"acp", "--stdio", "--add-dir", "x"})
			want := []string{filepath.Join(home, ".gemini", "antigravity-cli", "brain"), filepath.Join(home, ".gemini", "antigravity", "brain")}
			if !slices.Equal(official, want) {
				t.Fatalf("official roots: %v", official)
			}
			if _, app := DataDirs(home, []string{"--gemini-dir=g", "--app_data_dir=data"}); app != filepath.Join(home, "g", "data") {
				t.Fatalf("--flag=value forms: %q", app)
			}
		})
	}
}
