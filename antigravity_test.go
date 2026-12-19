package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"connectrpc.com/connect"

	"vantaloom.dev/plugins/acp-antigravity/transcript"
	acphostv1 "vantaloom.dev/proto/gen/vantaloom/plugins/acp_host/v1"
	"vantaloom.dev/sdk/go/acp/adapterkit"
)

func TestAntigravityLaunchPreservesHomeAndUsesRelativeGeminiDir(t *testing.T) {
	ctx := context.Background()
	fakeHome := t.TempDir()
	fakeRuntimeDir := filepath.Join(t.TempDir(), "rt-data")
	fakeBin := filepath.Join(t.TempDir(), "agy.exe")
	if err := os.WriteFile(fakeBin, []byte("stub"), 0o755); err != nil {
		t.Fatalf("write stub binary: %v", err)
	}

	h := adapterkit.NewHandler(antigravityAdapterSpec(
		func() (string, error) { return fakeHome, nil },
		func() []string { return []string{filepath.Join(fakeHome, "brain")} },
	))

	// 1. DIRECT_ENDPOINT without direct_base_url must fail fast
	_, err := h.PrepareLaunch(ctx, connect.NewRequest(&acphostv1.PrepareLaunchRequest{
		TrackMode:      acphostv1.AgentTrackMode_AGENT_TRACK_MODE_DIRECT_ENDPOINT,
		RuntimeDataDir: fakeRuntimeDir,
		UserOverride: &acphostv1.RuntimeOverrideConfig{
			ExecutablePath: fakeBin,
		},
	}))
	if err == nil {
		t.Fatal("expected missing direct_base_url on DIRECT_ENDPOINT to fail fast")
	}

	// 2. DIRECT_ENDPOINT with empty API key & DirectHeaders must NOT inject fake "direct-relay" or hijack HOME/USERPROFILE
	res, err := h.PrepareLaunch(ctx, connect.NewRequest(&acphostv1.PrepareLaunchRequest{
		TrackMode:      acphostv1.AgentTrackMode_AGENT_TRACK_MODE_DIRECT_ENDPOINT,
		RuntimeDataDir: fakeRuntimeDir,
		DirectBaseUrl:  "https://relay.example.com/v1",
		DirectApiKey:   "",
		DirectHeaders:  map[string]string{"X-Custom-Tenant": "acme"},
		ModelId:        "gemini-2.5-pro",
		UserOverride: &acphostv1.RuntimeOverrideConfig{
			ExecutablePath: fakeBin,
		},
	}))
	if err != nil {
		t.Fatalf("PrepareLaunch DIRECT_ENDPOINT: %v", err)
	}
	plan := res.Msg.GetPlan()

	for _, kv := range plan.GetEnv() {
		if strings.HasPrefix(kv, "HOME=") || strings.HasPrefix(kv, "USERPROFILE=") {
			t.Fatalf("must NOT hijack HOME or USERPROFILE, got %q", kv)
		}
		if strings.Contains(kv, "direct-relay") {
			t.Fatalf("must NOT inject fake 'direct-relay' token, got %q", kv)
		}
	}

	args := plan.GetArgs()
	gIdx := slices.Index(args, "--gemini-dir")
	aIdx := slices.Index(args, "--app-data-dir")
	if gIdx < 0 || gIdx+1 >= len(args) || aIdx < 0 || aIdx+1 >= len(args) {
		t.Fatalf("expected relative --gemini-dir and --app-data-dir in args, got %v", args)
	}
	relGemini := args[gIdx+1]
	relApp := args[aIdx+1]
	if filepath.IsAbs(relGemini) || !strings.HasPrefix(relGemini, ".vantaloom-agy/") || !strings.HasSuffix(relGemini, "/.gemini") {
		t.Fatalf("unexpected --gemini-dir %q", relGemini)
	}
	// agy resolves --app-data-dir under the gemini folder: its own name, not a home-relative path (isolated_home.go).
	if relApp != "antigravity-cli" {
		t.Fatalf("unexpected --app-data-dir %q", relApp)
	}

	if len(plan.GetEphemeralCleanupPaths()) == 0 {
		t.Fatal("expected ephemeral session directory in EphemeralCleanupPaths")
	}
	cfgPath := filepath.Join(fakeHome, filepath.FromSlash(relGemini), "config", "config.json")
	rawCfg, err := os.ReadFile(cfgPath)
	if err != nil {
		t.Fatalf("read materialized config.json: %v", err)
	}
	if strings.Contains(string(rawCfg), "direct-relay") {
		t.Fatalf("config.json must not contain fake direct-relay key: %s", string(rawCfg))
	}
	var parsedCfg map[string]any
	if err := json.Unmarshal(rawCfg, &parsedCfg); err != nil {
		t.Fatalf("unmarshal config.json: %v", err)
	}
	gw, _ := parsedCfg["gateway"].(map[string]any)
	hdrs, _ := gw["headers"].(map[string]any)
	if hdrs["X-Custom-Tenant"] != "acme" {
		t.Fatalf("expected DirectHeaders in gateway.headers, got %v", gw)
	}

	// Native tools stay; the Vantaloom mount carries only the cross-agent tools (E4: installed MCP servers, memory).
	if plan.GetOmitMcpInSessionNew() || !plan.GetCrossAgentToolsOnly() {
		t.Fatalf("expected DIRECT_ENDPOINT to mount Vantaloom MCP with cross-agent tools only (omit=%v crossAgentOnly=%v)",
			plan.GetOmitMcpInSessionNew(), plan.GetCrossAgentToolsOnly())
	}

	// 3. CUSTOM_GATEWAY with StripNativeTools=true must propagate disableBuiltInTools=true and expose HTTP MCP via session/new
	gwRes, err := h.PrepareLaunch(ctx, connect.NewRequest(&acphostv1.PrepareLaunchRequest{
		TrackMode:        acphostv1.AgentTrackMode_AGENT_TRACK_MODE_CUSTOM_GATEWAY,
		RuntimeDataDir:   fakeRuntimeDir,
		GatewayBaseUrl:   "http://127.0.0.1:41990/v3/llm-proxy",
		StripNativeTools: true,
		HttpMcpEndpoint: &acphostv1.AcpMcpEndpoint{
			Url: "http://127.0.0.1:41990/mcp",
		},
		UserOverride: &acphostv1.RuntimeOverrideConfig{
			ExecutablePath: fakeBin,
		},
	}))
	if err != nil {
		t.Fatalf("PrepareLaunch CUSTOM_GATEWAY: %v", err)
	}
	if gwRes.Msg.GetPlan().GetOmitMcpInSessionNew() {
		t.Fatal("expected CUSTOM_GATEWAY to keep OmitMcpInSessionNew=false so agy acp receives HTTP MCP in session/new")
	}
	var meta map[string]any
	if err := json.Unmarshal([]byte(gwRes.Msg.GetPlan().GetSessionNewMetaJson()), &meta); err != nil {
		t.Fatalf("unmarshal SessionNewMetaJson: %v", err)
	}
	// H1: agy cannot switch its tools off, so there is no strip mode — a strip request (an older agent setting) is
	// launched like keep-native: nothing asks agy to disable its tools, the mount leaves out what agy has itself.
	if _, asked := meta["disableBuiltInTools"]; asked {
		t.Fatalf("no strip mode for agy, got %v", meta)
	}
	if omit := gwRes.Msg.GetPlan().GetMountOmitTools(); len(omit) == 0 {
		t.Fatal("a strip request is launched like keep-native (the mount omits what agy has itself)")
	}
	if !antigravityAdapterSpec(nil, nil).NativeToolsLocked {
		t.Fatal("the adapter declares its native tools locked")
	}

	// 4. CUSTOM_GATEWAY keeping native tools: the mount leaves out what agy has itself, keeps search (E5 S1).
	keepRes, err := h.PrepareLaunch(ctx, connect.NewRequest(&acphostv1.PrepareLaunchRequest{
		TrackMode:       acphostv1.AgentTrackMode_AGENT_TRACK_MODE_CUSTOM_GATEWAY,
		RuntimeDataDir:  fakeRuntimeDir,
		GatewayBaseUrl:  "http://127.0.0.1:41990/v3/llm-proxy",
		HttpMcpEndpoint: &acphostv1.AcpMcpEndpoint{Url: "http://127.0.0.1:41990/mcp"},
		UserOverride:    &acphostv1.RuntimeOverrideConfig{ExecutablePath: fakeBin},
	}))
	if err != nil {
		t.Fatalf("PrepareLaunch CUSTOM_GATEWAY keep-native: %v", err)
	}
	omit := map[string]bool{}
	for _, n := range keepRes.Msg.GetPlan().GetMountOmitTools() {
		omit[n] = true
	}
	for _, n := range []string{"vantaloom_read_file", "vantaloom_write_file", "vantaloom_edit_file", "vantaloom_exec", "vantaloom_process_kill"} {
		if !omit[n] {
			t.Fatalf("keep-native gateway should omit %s, got %v", n, keepRes.Msg.GetPlan().GetMountOmitTools())
		}
	}
	if omit["vantaloom_glob"] || omit["vantaloom_grep"] || keepRes.Msg.GetPlan().GetCrossAgentToolsOnly() {
		t.Fatalf("keep-native gateway keeps search and the full mount otherwise: omit=%v", keepRes.Msg.GetPlan().GetMountOmitTools())
	}
	// H11: agy's own search_web stays (the gateway answers it with real results), so not the plugin's search; the
	// plugin's reader is mounted (agy has none). The gateway is told how to recognise agy's search requests.
	if !omit["vantaloom_web_search"] || omit["vantaloom_web_read"] {
		t.Fatalf("keep-native gateway web tools: omit=%v", keepRes.Msg.GetPlan().GetMountOmitTools())
	}
	if !strings.Contains(strings.Join(keepRes.Msg.GetPlan().GetEnv(), " "), `"X-Vantaloom-Search-Request-Prefix":"You are a search engine bot."`) {
		t.Fatalf("gateway headers do not name agy's search prompt: %v", keepRes.Msg.GetPlan().GetEnv())
	}
}

func TestAntigravityTranscriptRoundTripPreservesThoughtToolAndWorkspaceFilter(t *testing.T) {
	brainRoot := t.TempDir()
	wsA := filepath.Join(t.TempDir(), "proj-a")
	wsB := filepath.Join(t.TempDir(), "proj-b")

	destA := filepath.Join(brainRoot, "sess-a", ".system_generated", "logs", "transcript.jsonl")
	destB := filepath.Join(brainRoot, "sess-b", ".system_generated", "logs", "transcript.jsonl")

	roundsA := []*acphostv1.CanonicalRound{
		{
			RoundId:       "r-1",
			SourceModelId: "gemini-2.5-pro",
			Items: []*acphostv1.CanonicalTurnItem{
				{Kind: "user", Text: "Inspect main.go"},
				{Kind: "thought", Text: "Reading main.go first."},
				{Kind: "tool", CallId: "c-1", ToolName: "read_file", ArgumentsJson: `{"path":"main.go"}`, OutputText: "package main\n"},
				{Kind: "assistant", Text: "main.go looks clean."},
			},
		},
	}
	if _, _, err := transcript.ExportAntigravityTranscript(destA, "sess-a", wsA, roundsA); err != nil {
		t.Fatalf("ExportAntigravityTranscript A: %v", err)
	}
	if _, _, err := transcript.ExportAntigravityTranscript(destB, "sess-b", wsB, []*acphostv1.CanonicalRound{
		{
			RoundId: "r-2",
			Items:   []*acphostv1.CanonicalTurnItem{{Kind: "user", Text: "Other workspace"}},
		},
	}); err != nil {
		t.Fatalf("ExportAntigravityTranscript B: %v", err)
	}

	listed, err := listAgySessions(func() []string { return []string{brainRoot} })(context.Background(),
		&acphostv1.AcpAdapterServiceListExternalSessionsRequest{WorkspaceCwd: wsA, Limit: 20})
	if err != nil {
		t.Fatalf("listAgySessions: %v", err)
	}
	if filtered := listed.GetSessions(); len(filtered) != 1 || filtered[0].GetSessionId() != "sess-a" {
		t.Fatalf("expected WorkspaceCwd filter to return only sess-a, got %+v", filtered)
	}

	_, impCwd, impRounds, err := transcript.ImportAntigravityTranscript(destA)
	if err != nil {
		t.Fatalf("ImportAntigravityTranscript: %v", err)
	}
	if impCwd != wsA {
		t.Fatalf("expected imported cwd %q, got %q", wsA, impCwd)
	}
	if len(impRounds) != 1 || len(impRounds[0].GetItems()) != 4 {
		t.Fatalf("expected 4 items (user, thought, tool, assistant), got %+v", impRounds)
	}
	items := impRounds[0].GetItems()
	if items[1].GetKind() != "thought" || items[1].GetText() != "Reading main.go first." {
		t.Fatalf("thought item lost or corrupted: %+v", items[1])
	}
	if items[2].GetKind() != "tool" || items[2].GetToolName() != "read_file" || items[2].GetOutputText() != "package main\n" {
		t.Fatalf("tool item lost or corrupted: %+v", items[2])
	}
	if items[3].GetKind() != "assistant" || items[3].GetText() != "main.go looks clean." {
		t.Fatalf("assistant item lost or corrupted: %+v", items[3])
	}
}

// L54: a brain folder chosen in the import dialog replaces the default ones (an Antigravity folder counts as its brain).
func TestListReadsTheChosenBrainFolder(t *testing.T) {
	agy := t.TempDir()
	brain := filepath.Join(agy, "brain")
	dest := filepath.Join(brain, "sess-x", ".system_generated", "logs", "transcript.jsonl")
	if _, _, err := transcript.ExportAntigravityTranscript(dest, "sess-x", "", []*acphostv1.CanonicalRound{
		{RoundId: "r", Items: []*acphostv1.CanonicalTurnItem{{Kind: "user", Text: "hello"}}},
	}); err != nil {
		t.Fatal(err)
	}
	none := func() []string { return []string{filepath.Join(agy, "elsewhere")} }
	res, err := listAgySessions(none)(context.Background(), &acphostv1.AcpAdapterServiceListExternalSessionsRequest{
		UserOverride: &acphostv1.RuntimeOverrideConfig{SessionStoreDir: agy},
	})
	if err != nil || res.GetTotal() != 1 || res.GetStoreDirs()[0] != brain {
		t.Fatalf("chosen folder: %+v %v", res, err)
	}
	if _, err := listAgySessions(none)(context.Background(), &acphostv1.AcpAdapterServiceListExternalSessionsRequest{
		UserOverride: &acphostv1.RuntimeOverrideConfig{SessionStoreDir: filepath.Join(agy, "gone")},
	}); err == nil {
		t.Fatal("a missing chosen folder must be an error")
	}
}
