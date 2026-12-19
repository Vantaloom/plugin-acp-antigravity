package main

import (
	"slices"
	"strings"
	"testing"

	"vantaloom.dev/plugins/acp-antigravity/transcript"
)

func TestAntigravityCrossPlatformSearchDirsAndSubscriptionPaths(t *testing.T) {
	darwinDirs := antigravityExtraSearchDirsFor("darwin", "/Users/alice", "")
	for _, want := range []string{"/opt/homebrew/bin", "/usr/local/bin", "/Applications/Antigravity.app/Contents/Resources/app/bin"} {
		if !slices.Contains(darwinDirs, want) {
			t.Fatalf("darwin ExtraSearchDirs missing %q: %v", want, darwinDirs)
		}
	}

	linuxDirs := antigravityExtraSearchDirsFor("linux", "/home/alice", "")
	if !slices.Contains(linuxDirs, "/usr/local/bin") {
		t.Fatalf("linux ExtraSearchDirs missing /usr/local/bin: %v", linuxDirs)
	}

	darwinSub := antigravitySubscriptionCandidatesFor("darwin", "/Users/alice", "")
	sawDarwinScope := false
	sawAcpToken := false
	for _, c := range darwinSub {
		if c.label == "~/Library/Application Support/Antigravity/credential-user-scope" {
			sawDarwinScope = true
		}
		if c.label == "~/.gemini/antigravity-acp/acp_token.json" {
			sawAcpToken = true
		}
	}
	if !sawDarwinScope || !sawAcpToken {
		t.Fatalf("darwin subscription probes incomplete: %+v", darwinSub)
	}

	linuxSub := antigravitySubscriptionCandidatesFor("linux", "/home/alice", "")
	sawLinuxScope := false
	for _, c := range linuxSub {
		if c.label == "~/.config/Antigravity/credential-user-scope" {
			sawLinuxScope = true
		}
	}
	if !sawLinuxScope {
		t.Fatalf("linux subscription probes missing ~/.config/Antigravity/credential-user-scope: %+v", linuxSub)
	}
}

func TestAntigravityLinuxCABundleResolution(t *testing.T) {
	env := map[string]string{"NIX_SSL_CERT_FILE": "/nix/store/hash-ca/etc/ssl/certs/ca-bundle.crt"}
	files := map[string]bool{
		"/nix/store/hash-ca/etc/ssl/certs/ca-bundle.crt": true,
		"/etc/pki/tls/certs/ca-bundle.crt":               true,
	}
	getenv := func(k string) string { return env[k] }
	exists := func(p string) bool { return files[p] }

	if got := resolveAntigravityLinuxCABundle("darwin", getenv, exists); got != "" {
		t.Fatalf("expected non-linux to skip CA bundle override, got %q", got)
	}
	if got := resolveAntigravityLinuxCABundle("linux", getenv, exists); got != "/nix/store/hash-ca/etc/ssl/certs/ca-bundle.crt" {
		t.Fatalf("expected NIX_SSL_CERT_FILE on linux, got %q", got)
	}
	delete(env, "NIX_SSL_CERT_FILE")
	if got := resolveAntigravityLinuxCABundle("linux", getenv, exists); got != "/etc/pki/tls/certs/ca-bundle.crt" {
		t.Fatalf("expected Fedora/RHEL fallback CA bundle, got %q", got)
	}
	env["SSL_CERT_FILE"] = "/custom/ca.pem"
	if got := resolveAntigravityLinuxCABundle("linux", getenv, exists); got != "" {
		t.Fatalf("expected user SSL_CERT_FILE to suppress override, got %q", got)
	}
}

func TestAntigravityCandidateBinsAndWorkspaceCaseSensitivity(t *testing.T) {
	spec := antigravityAdapterSpec(nil, nil)
	if !slices.Contains(spec.CandidateBins, "agy") || !slices.Contains(spec.CandidateBins, "antigravity") {
		t.Fatalf("expected CandidateBins to include both 'agy' and 'antigravity', got %v", spec.CandidateBins)
	}
	if !transcript.SameWorkspacePathForOS("windows", `D:\Work\Repo`, `d:\work\repo`) {
		t.Fatalf("expected case-insensitive Windows workspace match")
	}
	if transcript.SameWorkspacePathForOS("linux", "/home/alice/Work", "/home/alice/work") {
		t.Fatalf("expected case-sensitive Linux workspace comparison")
	}
	if !strings.HasSuffix(strings.Join(spec.CandidateBins, ","), "agy_acp_server") {
		t.Fatalf("unexpected CandidateBins order: %v", spec.CandidateBins)
	}
	if !spec.KeepsOwnSkillsAllTracks {
		t.Fatal("expected Antigravity to set KeepsOwnSkillsAllTracks=true")
	}
	signedURL := "https://storage.googleapis.com/releases/cli_linux_x64.tar.gz?Expires=1799999999&Signature=abc123"
	if gotBase := agyURLBaseFilename(signedURL); gotBase != "cli_linux_x64.tar.gz" {
		t.Fatalf("expected query-stripped filename cli_linux_x64.tar.gz, got %q", gotBase)
	}
	if fmtName, binName := detectAgyArchiveAndBinary("linux", signedURL); fmtName != "tar.gz" || binName != "antigravity" {
		t.Fatalf("expected tar.gz/antigravity for signed URL, got %s/%s", fmtName, binName)
	}
}
