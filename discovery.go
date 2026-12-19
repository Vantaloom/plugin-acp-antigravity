package main

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
)

func antigravityExtraSearchDirs() []string {
	home, _ := os.UserHomeDir()
	return antigravityExtraSearchDirsFor(runtime.GOOS, home, os.Getenv("LOCALAPPDATA"))
}

func antigravityExtraSearchDirsFor(goos, home, localAppData string) []string {
	var dirs []string
	if strings.TrimSpace(home) != "" {
		dirs = append(dirs,
			filepath.Join(home, ".gemini", "bin"),
			filepath.Join(home, ".local", "bin"),
		)
	}
	switch goos {
	case "windows":
		if strings.TrimSpace(localAppData) != "" {
			dirs = append(dirs,
				filepath.Join(localAppData, "agy", "bin"),
				filepath.Join(localAppData, "agy"),
				filepath.Join(localAppData, "Programs", "Antigravity", "bin"),
				filepath.Join(localAppData, "Programs", "Antigravity", "resources", "app", "bin"),
			)
		}
	case "darwin":
		dirs = append(dirs,
			"/opt/homebrew/bin",
			"/usr/local/bin",
			"/Applications/Antigravity.app/Contents/Resources/app/bin",
		)
	default:
		dirs = append(dirs, "/usr/local/bin")
	}
	return dirs
}

type agySubscriptionProbeCandidate struct {
	path  string
	label string
}

func antigravitySubscriptionCandidatesFor(goos, home, appData string) []agySubscriptionProbeCandidate {
	var candidates []agySubscriptionProbeCandidate
	switch goos {
	case "windows":
		if strings.TrimSpace(appData) != "" {
			candidates = append(candidates,
				agySubscriptionProbeCandidate{filepath.Join(appData, "Antigravity", "credential-user-scope"), "%APPDATA%/Antigravity/credential-user-scope"},
			)
		}
	case "darwin":
		if strings.TrimSpace(home) != "" {
			candidates = append(candidates,
				agySubscriptionProbeCandidate{filepath.Join(home, "Library", "Application Support", "Antigravity", "credential-user-scope"), "~/Library/Application Support/Antigravity/credential-user-scope"},
			)
		}
	default:
		if strings.TrimSpace(home) != "" {
			candidates = append(candidates,
				agySubscriptionProbeCandidate{filepath.Join(home, ".config", "Antigravity", "credential-user-scope"), "~/.config/Antigravity/credential-user-scope"},
			)
		}
	}
	if strings.TrimSpace(home) != "" {
		candidates = append(candidates,
			agySubscriptionProbeCandidate{filepath.Join(home, ".gemini", "antigravity-acp", "acp_token.json"), "~/.gemini/antigravity-acp/acp_token.json"},
			agySubscriptionProbeCandidate{filepath.Join(home, ".gemini", "antigravity-cli", "antigravity-oauth-token"), "~/.gemini/antigravity-cli/antigravity-oauth-token"},
			agySubscriptionProbeCandidate{filepath.Join(home, ".gemini", "antigravity", "user_settings.pb"), "~/.gemini/antigravity/user_settings.pb"},
			agySubscriptionProbeCandidate{filepath.Join(home, ".gemini", "antigravity", "installation_id"), "~/.gemini/antigravity/installation_id"},
			agySubscriptionProbeCandidate{filepath.Join(home, ".gemini", "oauth_creds.json"), "~/.gemini/oauth_creds.json"},
		)
	}
	return candidates
}

func detectAntigravityGoogleSubscription() (bool, string) {
	home, _ := os.UserHomeDir()
	for _, c := range antigravitySubscriptionCandidatesFor(runtime.GOOS, home, os.Getenv("APPDATA")) {
		if st, err := os.Stat(c.path); err == nil && !st.IsDir() && st.Size() > 2 {
			return true, c.label
		}
	}
	return false, ""
}

// resolveAntigravityLinuxCABundle locates a system CA certificate bundle on Linux distributions where Antigravity's
// bundled runtime may look at a Debian-only path (e.g. NixOS, Fedora/RHEL, Arch, Alpine).
func resolveAntigravityLinuxCABundle(goos string, getenv func(string) string, fileExists func(string) bool) string {
	if goos != "linux" {
		return ""
	}
	if strings.TrimSpace(getenv("SSL_CERT_FILE")) != "" || strings.TrimSpace(getenv("SSL_CERT_DIR")) != "" {
		return ""
	}
	for _, cand := range []string{
		strings.TrimSpace(getenv("NIX_SSL_CERT_FILE")),
		"/etc/ssl/certs/ca-bundle.crt",
		"/etc/ssl/certs/ca-certificates.crt",
		"/etc/pki/tls/certs/ca-bundle.crt",
		"/etc/ssl/cert.pem",
	} {
		if cand != "" && strings.HasPrefix(cand, "/") && fileExists(cand) {
			return cand
		}
	}
	return ""
}
