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

	acphostv1 "vantaloom.dev/proto/gen/vantaloom/plugins/acp_host/v1"
	"vantaloom.dev/sdk/go/acp/adapterkit"
)

// E6: available models are per conversation. Antigravity writes a model list into its config (its model picker and
// swarm choose from it), so it gets only the conversation's — gateway: the listing asks the gateway for just those
// (`only`); direct: the agent's direct models cut down to them — and says so (conversation_models_baked) so the host
// restarts it when the list changes. An older conversation without a list is not limited.
func TestAntigravityModelListIsTheConversations(t *testing.T) {
	ctx := context.Background()
	fakeHome := t.TempDir()
	fakeBin := filepath.Join(t.TempDir(), "agy.exe")
	if err := os.WriteFile(fakeBin, []byte("stub"), 0o755); err != nil {
		t.Fatal(err)
	}
	h := adapterkit.NewHandler(antigravityAdapterSpec(
		func() (string, error) { return fakeHome, nil },
		func() []string { return nil },
	))
	config := func(plan *acphostv1.AcpLaunchPlan) map[string]any {
		t.Helper()
		args := plan.GetArgs()
		i := slices.Index(args, "--gemini-dir")
		raw, err := os.ReadFile(filepath.Join(fakeHome, filepath.FromSlash(args[i+1]), "config", "config.json"))
		if err != nil {
			t.Fatal(err)
		}
		var cfg map[string]any
		if err := json.Unmarshal(raw, &cfg); err != nil {
			t.Fatal(err)
		}
		models, _ := cfg["models"].(map[string]any)
		return models
	}
	gateway := func(restricted bool, ids ...string) (*acphostv1.AcpLaunchPlan, map[string]any) {
		res, err := h.PrepareLaunch(ctx, connect.NewRequest(&acphostv1.PrepareLaunchRequest{
			TrackMode: acphostv1.AgentTrackMode_AGENT_TRACK_MODE_CUSTOM_GATEWAY, RuntimeDataDir: t.TempDir(),
			GatewayBaseUrl: "http://127.0.0.1:41990/v3/llm-proxy", ModelId: "ch1::a",
			HttpMcpEndpoint:      &acphostv1.AcpMcpEndpoint{Url: "http://127.0.0.1:41990/mcp"},
			UserOverride:         &acphostv1.RuntimeOverrideConfig{ExecutablePath: fakeBin},
			ConversationModelIds: ids, ConversationModelsRestricted: restricted,
		}))
		if err != nil {
			t.Fatal(err)
		}
		return res.Msg.GetPlan(), config(res.Msg.GetPlan())
	}
	plan, models := gateway(true, "ch1::a", "ch2::b")
	src, _ := models["listSource"].(string)
	if !strings.Contains(src, "&only=ch1%3A%3Aa%2Cch2%3A%3Ab") || !plan.GetConversationModelsBaked() {
		t.Fatalf("gateway listSource=%q baked=%v", src, plan.GetConversationModelsBaked())
	}
	plan, models = gateway(false)
	if src, _ := models["listSource"].(string); strings.Contains(src, "only=") || plan.GetConversationModelsBaked() {
		t.Fatalf("an older conversation is not limited: %q baked=%v", src, plan.GetConversationModelsBaked())
	}

	res, err := h.PrepareLaunch(ctx, connect.NewRequest(&acphostv1.PrepareLaunchRequest{
		TrackMode: acphostv1.AgentTrackMode_AGENT_TRACK_MODE_DIRECT_ENDPOINT, RuntimeDataDir: t.TempDir(),
		DirectBaseUrl: "https://relay.example.com/v1", ModelId: "m1",
		UserOverride: &acphostv1.RuntimeOverrideConfig{ExecutablePath: fakeBin,
			DirectModels: []*acphostv1.OfficialModelOption{{Id: "m1"}, {Id: "m2"}, {Id: "m3"}}},
		ConversationModelIds: []string{"m1", "m3"}, ConversationModelsRestricted: true,
	}))
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	list, _ := config(res.Msg.GetPlan())["list"].([]any)
	for _, m := range list {
		ids = append(ids, m.(map[string]any)["modelId"].(string))
	}
	if !slices.Equal(ids, []string{"m1", "m3"}) || !res.Msg.GetPlan().GetConversationModelsBaked() {
		t.Fatalf("direct list %v baked=%v", ids, res.Msg.GetPlan().GetConversationModelsBaked())
	}
}

// E6 D: on the gateway track each invoke_subagent Model tier the conversation set runs on its model
// (AGY_LLM_GATEWAY_TIER_*), the plan reports the mapping for the host's notice, and unset tiers stay unset (they
// fall back to the caller's model). Direct mode is never touched.
func TestAntigravitySubagentTiers(t *testing.T) {
	ctx := context.Background()
	fakeHome := t.TempDir()
	fakeBin := filepath.Join(t.TempDir(), "agy.exe")
	if err := os.WriteFile(fakeBin, []byte("stub"), 0o755); err != nil {
		t.Fatal(err)
	}
	h := adapterkit.NewHandler(antigravityAdapterSpec(func() (string, error) { return fakeHome, nil }, func() []string { return nil }))
	slots := map[string]string{"pro": "ch1::big", "flash": "ch2::small", "turbo": "ch3::x"}
	res, err := h.PrepareLaunch(ctx, connect.NewRequest(&acphostv1.PrepareLaunchRequest{
		TrackMode: acphostv1.AgentTrackMode_AGENT_TRACK_MODE_CUSTOM_GATEWAY, RuntimeDataDir: t.TempDir(),
		GatewayBaseUrl: "http://127.0.0.1:41990/v3/llm-proxy", ModelId: "ch1::main",
		HttpMcpEndpoint:    &acphostv1.AcpMcpEndpoint{Url: "http://127.0.0.1:41990/mcp"},
		UserOverride:       &acphostv1.RuntimeOverrideConfig{ExecutablePath: fakeBin},
		SubagentModelSlots: slots,
	}))
	if err != nil {
		t.Fatal(err)
	}
	plan := res.Msg.GetPlan()
	env := strings.Join(plan.GetEnv(), "\n")
	if !strings.Contains(env, "AGY_LLM_GATEWAY_TIER_PRO=ch1::big") || !strings.Contains(env, "AGY_LLM_GATEWAY_TIER_FLASH=ch2::small") ||
		strings.Contains(env, "AGY_LLM_GATEWAY_TIER_FLASH_LITE") || strings.Contains(env, "ch3::x") {
		t.Fatalf("tier env:\n%s", env)
	}
	var aliases []string
	for _, a := range plan.GetSubagentModelAliases() {
		aliases = append(aliases, a.GetAlias()+"="+a.GetModelId())
	}
	if strings.Join(aliases, " ") != "flash=ch2::small pro=ch1::big" || !strings.Contains(plan.GetSubagentModelChoice(), "invoke_subagent") {
		t.Fatalf("reported mapping: %v %q", aliases, plan.GetSubagentModelChoice())
	}

	direct, err := h.PrepareLaunch(ctx, connect.NewRequest(&acphostv1.PrepareLaunchRequest{
		TrackMode: acphostv1.AgentTrackMode_AGENT_TRACK_MODE_DIRECT_ENDPOINT, RuntimeDataDir: t.TempDir(),
		DirectBaseUrl: "https://relay.example.com/v1", ModelId: "m1",
		UserOverride:       &acphostv1.RuntimeOverrideConfig{ExecutablePath: fakeBin},
		SubagentModelSlots: slots,
	}))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(strings.Join(direct.Msg.GetPlan().GetEnv(), "\n"), "AGY_LLM_GATEWAY_TIER_") {
		t.Fatal("direct mode gets no tiers")
	}
}
