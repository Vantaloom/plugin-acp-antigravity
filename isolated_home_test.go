package main

import (
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"vantaloom.dev/plugins/acp-antigravity/relay"
)

// The isolated home's flags make agy write where the plugin (the relay's brain roots, the fork cleanup, the session's
// cleanup path) looks: one ~/.vantaloom-agy/<token>/ folder, the app data under its .gemini — never the home-relative
// path a second time (12-17 real machine: …\.gemini\.vantaloom-agy\sess-…\app). Windows-style and POSIX homes.
func TestIsolatedAgyHomeLayout(t *testing.T) {
	for _, home := range []string{`C:\Users\someone`, "/home/someone"} {
		t.Run(home, func(t *testing.T) {
			iso := isolatedAgyHome(home, "sess-d7a95d8514be64b3")
			if iso.root != filepath.Join(home, ".vantaloom-agy", "sess-d7a95d8514be64b3") ||
				iso.geminiDir != filepath.Join(iso.root, ".gemini") ||
				iso.appDataDir != filepath.Join(iso.root, ".gemini", "antigravity-cli") {
				t.Fatalf("layout: %+v", iso)
			}
			// The flags agy gets: the gemini folder relative to the home (forward slashes, no drive), the app data
			// folder a plain name (agy refuses a rooted one and resolves it under the gemini folder).
			if iso.geminiArg != ".vantaloom-agy/sess-d7a95d8514be64b3/.gemini" || strings.ContainsAny(iso.geminiArg, `\:`) {
				t.Fatalf("--gemini-dir %q", iso.geminiArg)
			}
			if iso.appDataArg != "antigravity-cli" || strings.ContainsAny(iso.appDataArg, `/\:`) {
				t.Fatalf("--app-data-dir %q", iso.appDataArg)
			}
			if n := strings.Count(iso.appDataDir, ".vantaloom-agy"); n != 1 {
				t.Fatalf("the isolated path appears %d times in %q", n, iso.appDataDir)
			}
			// What agy makes of the flags is where the plugin looks.
			args := append([]string{"acp", "--stdio", "--disable-telemetry"}, iso.args()...)
			gemini, app := relay.DataDirs(home, args)
			if gemini != iso.geminiDir || app != iso.appDataDir {
				t.Fatalf("agy resolves to %q / %q, the plugin expects %q / %q", gemini, app, iso.geminiDir, iso.appDataDir)
			}
			if roots := relay.BrainRoots(home, args); !slices.Equal(roots, []string{filepath.Join(iso.appDataDir, "brain")}) {
				t.Fatalf("brain roots: %v", roots)
			}
			if !strings.HasPrefix(app, iso.root) {
				t.Fatalf("the app data %q is outside the folder the session deletes (%q)", app, iso.root)
			}
		})
	}
}
