package main

import (
	"strings"

	acphostv1 "vantaloom.dev/proto/gen/vantaloom/plugins/acp_host/v1"
	"vantaloom.dev/sdk/go/acp/adapterkit"
)

// Sub-agent models for Antigravity's own sub-agents (E6 D, gateway track only — official subscription and direct
// mode are never touched). invoke_subagent's `Model` is a tier: inherit / flash_lite / flash / pro. In gateway mode
// agy resolves a tier through AGY_LLM_GATEWAY_TIER_{FLASH_LITE,FLASH,PRO} and sends that model id straight to the
// gateway; a tier left unset falls back to the caller's own model (measured with agy 1.5.x: no error either way).
// The conversation names a sub-agent model per tier (subagent_model_slots); the plan reports the mapping so the
// host's notice tells the agent exactly what each tier runs on.

// agyTierEnv: the conversation's slot name → agy's environment variable.
var agyTierEnv = map[string]string{
	"flash_lite": "AGY_LLM_GATEWAY_TIER_FLASH_LITE",
	"flash":      "AGY_LLM_GATEWAY_TIER_FLASH",
	"pro":        "AGY_LLM_GATEWAY_TIER_PRO",
}

// agyTierOrder is the order the notice lists the tiers in.
var agyTierOrder = []string{"flash_lite", "flash", "pro"}

func applyAgySubagentTiers(req *acphostv1.PrepareLaunchRequest, draft *adapterkit.LaunchDraft) {
	slots := req.GetSubagentModelSlots()
	for _, tier := range agyTierOrder {
		model := strings.TrimSpace(slots[tier])
		if model == "" {
			continue
		}
		draft.Env = append(draft.Env, agyTierEnv[tier]+"="+model)
		draft.SubagentModelAliases = append(draft.SubagentModelAliases, &acphostv1.SubagentModelAlias{Alias: tier, ModelId: model})
	}
	if len(draft.SubagentModelAliases) > 0 {
		draft.SubagentModelChoice = "The `Model` tiers of your invoke_subagent tool"
	}
}
