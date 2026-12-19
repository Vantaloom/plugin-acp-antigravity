package main

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	acphostv1 "vantaloom.dev/proto/gen/vantaloom/plugins/acp_host/v1"
	"vantaloom.dev/sdk/go/acp"
	"vantaloom.dev/sdk/go/acp/adapterkit"
)

func TestAntigravityLaunchDeclaresPerSessionBrainNativeDir(t *testing.T) {
	fakeHome := t.TempDir()
	customize := customizeAntigravityLaunch(func() (string, error) { return fakeHome, nil })

	// 1. Official track: points into user's ~/.gemini/antigravity-cli/brain/{acp_session_id} and is strictly read-only.
	offDraft := &adapterkit.LaunchDraft{
		ExecutablePath:     filepath.Join(fakeHome, "agy"),
		EffectiveTrackMode: acphostv1.AgentTrackMode_AGENT_TRACK_MODE_OFFICIAL_SUBSCRIPTION,
		SessionNewMeta:     map[string]any{},
	}
	offReq := &acphostv1.PrepareLaunchRequest{RuntimeDataDir: t.TempDir()}
	if err := customize(context.Background(), offReq, offDraft); err != nil {
		t.Fatal(err)
	}
	if len(offDraft.NativeDirs) != 1 {
		t.Fatalf("expected 1 native dir on official track, got %+v", offDraft.NativeDirs)
	}
	wantOfficial := filepath.Join(fakeHome, ".gemini", "antigravity-cli", "brain", acp.NativeDirACPSessionIDPlaceholder)
	if offDraft.NativeDirs[0].GetPath() != wantOfficial || !offDraft.NativeDirs[0].GetReadOnly() {
		t.Fatalf("unexpected official native dir: %+v (want %q readOnly=true)", offDraft.NativeDirs[0], wantOfficial)
	}

	// 2. Gateway track: points into isolated .vantaloom-agy/<token>/.gemini/antigravity-cli/brain/{acp_session_id}.
	gwDraft := &adapterkit.LaunchDraft{
		ExecutablePath:     filepath.Join(fakeHome, "agy"),
		EffectiveTrackMode: acphostv1.AgentTrackMode_AGENT_TRACK_MODE_CUSTOM_GATEWAY,
		SessionNewMeta:     map[string]any{},
	}
	gwReq := &acphostv1.PrepareLaunchRequest{
		RuntimeDataDir: t.TempDir(),
		GatewayBaseUrl: "http://127.0.0.1:8790/v3/llm-proxy",
	}
	if err := customize(context.Background(), gwReq, gwDraft); err != nil {
		t.Fatal(err)
	}
	if len(gwDraft.NativeDirs) != 1 {
		t.Fatalf("expected 1 native dir on gateway track, got %+v", gwDraft.NativeDirs)
	}
	gotGW := gwDraft.NativeDirs[0]
	if gotGW.GetReadOnly() || !strings.Contains(gotGW.GetPath(), ".vantaloom-agy") ||
		!strings.HasSuffix(gotGW.GetPath(), filepath.Join("antigravity-cli", "brain", acp.NativeDirACPSessionIDPlaceholder)) {
		t.Fatalf("unexpected gateway native dir: %+v", gotGW)
	}
}
