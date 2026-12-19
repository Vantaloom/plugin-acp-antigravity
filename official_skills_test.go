package main

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"connectrpc.com/connect"

	acphostv1 "vantaloom.dev/proto/gen/vantaloom/plugins/acp_host/v1"
	"vantaloom.dev/sdk/go/acp/adapterkit"
)

// G6: official subscription — MCP through session/new, the conversation's skills as an added workspace directory with
// .agents/skills (measured with agy 1.5.x: listed to the model like the user's own skills); ~/.gemini untouched.
func TestAntigravityOfficialMountsMCPAndSkills(t *testing.T) {
	home := t.TempDir()
	bin := filepath.Join(t.TempDir(), "agy.exe")
	if err := os.WriteFile(bin, []byte("stub"), 0o755); err != nil {
		t.Fatal(err)
	}
	skill := filepath.Join(t.TempDir(), "vtl-demo")
	_ = os.MkdirAll(skill, 0o700)
	_ = os.WriteFile(filepath.Join(skill, "SKILL.md"), []byte("---\nname: vtl-demo\ndescription: d\n---\n"), 0o600)
	h := adapterkit.NewHandler(antigravityAdapterSpec(func() (string, error) { return home, nil }, func() []string { return nil }))
	res, err := h.PrepareLaunch(context.Background(), connect.NewRequest(&acphostv1.PrepareLaunchRequest{
		TrackMode: acphostv1.AgentTrackMode_AGENT_TRACK_MODE_OFFICIAL_SUBSCRIPTION, RuntimeDataDir: t.TempDir(),
		UserOverride: &acphostv1.RuntimeOverrideConfig{ExecutablePath: bin},
		SkillFolders: []*acphostv1.SkillFolder{{Name: "vtl-demo", Dir: skill}},
	}))
	if err != nil {
		t.Fatal(err)
	}
	plan := res.Msg.GetPlan()
	if plan.GetOmitMcpInSessionNew() {
		t.Fatal("official subscription takes Vantaloom's MCP server through session/new")
	}
	args := plan.GetArgs()
	i := slices.Index(args, "--add-dir")
	if i < 0 || i+1 >= len(args) {
		t.Fatalf("no added skills directory: %v", args)
	}
	if _, err := os.Stat(filepath.Join(args[i+1], ".agents", "skills", "vtl-demo", "SKILL.md")); err != nil {
		t.Fatalf("skills directory: %v", err)
	}
	if slices.Contains(args, "--gemini-dir") {
		t.Fatal("official subscription keeps the user's own gemini dir")
	}
}
