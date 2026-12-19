// Binary `vantaloom-plugin-acp-antigravity` is a standalone, hot-replaceable ACP client adapter plugin
// providing `acp.adapter.antigravity` for Google `Antigravity` (`agy` CLI).
package main

import (
	"context"
	"os"
	"strings"

	"vantaloom.dev/plugins/acp-antigravity/transcript"
	acphostv1 "vantaloom.dev/proto/gen/vantaloom/plugins/acp_host/v1"
	"vantaloom.dev/proto/gen/vantaloom/plugins/web_search/v1/web_searchv1connect"
	"vantaloom.dev/sdk/go/acp/adapterkit"
	"vantaloom.dev/sdk/go/llmwire"
	"vantaloom.dev/sdk/go/plugin"
)

func antigravityAdapterSpec(resolveHome func() (string, error), resolveBrainRoots func() []string) adapterkit.Spec {
	if resolveHome == nil {
		resolveHome = os.UserHomeDir
	}
	if resolveBrainRoots == nil {
		resolveBrainRoots = transcript.DefaultBrainRoots
	}
	return adapterkit.Spec{
		DirectURLShape:               llmwire.CLIURLHostRoot,
		PluginID:                     "official.acp-antigravity",
		RuntimeID:                    "antigravity",
		DisplayName:                  "Antigravity",
		SortOrder:                    30,
		GovernanceTier:               acphostv1.AgentGovernanceTier_AGENT_GOVERNANCE_TIER_L2_HYBRID,
		CandidateBins:                []string{"agy", "antigravity", "agy_acp_server"},
		DefaultArgs:                  nil,
		ExtraSearchDirs:              antigravityExtraSearchDirs,
		SupportsMcpOverACP:           false,
		SupportsGatewayOverride:      true,
		SupportsDirectEndpoint:       true,
		SupportsSessionImport:        true,
		SupportsSessionExport:        true,
		SupportsHistoryRelay:         true,
		SupportsOfficialSubscription: true,
		NativeToolsLocked:            true,
		OfficialKeepsOwnContext:      true,
		// Antigravity retains real `$HOME` on gateway/direct tracks so `~/.agents/skills` is always read natively (P1-01).
		KeepsOwnSkillsAllTracks:    true,
		WorkspaceRuleFiles:         []string{"GEMINI.md", "AGENTS.md"},
		MCPMountPrefixes:           antigravityMCPMountPrefixes,
		ToolAssimilationRules:      antigravityToolAssimilationRules,
		QueryOfficialQuota:         queryAgyOfficialQuota,
		ResolveDownload:            resolveAgyDownload,
		InstallSources:             agyInstallSources,
		// L42: tested from agy 1.5.x (docs/agent-toolsets.md); no newest bound measured.
		MinVersion:    "1.5.0",
		VersionedBins: []string{"agy", "antigravity"},
		InstallHint:                "Google Antigravity CLI (agy)",
		DefaultTrackMode:           acphostv1.AgentTrackMode_AGENT_TRACK_MODE_OFFICIAL_SUBSCRIPTION,
		OfficialRelayStrategy:      acphostv1.HistoryRelayStrategy_HISTORY_RELAY_STRATEGY_SAFE_PROMPT_HANDOFF,
		CustomRelayStrategy:        acphostv1.HistoryRelayStrategy_HISTORY_RELAY_STRATEGY_SAFE_PROMPT_HANDOFF,
		DetectOfficialSubscription: detectAntigravityGoogleSubscription,
		ListContextSources:         antigravityContextSources(resolveHome),
		CustomizeLaunch:            customizeAntigravityLaunch(resolveHome),
		ListExternalSessions:       listAgySessions(resolveBrainRoots),
		ImportExternalSession:      importAgySession(resolveBrainRoots),
		ExportExternalSession: func(_ context.Context, req *acphostv1.AcpAdapterServiceExportExternalSessionRequest) (*acphostv1.AcpAdapterServiceExportExternalSessionResponse, error) {
			sid := strings.TrimSpace(req.GetConversationId())
			dest, written, err := transcript.ExportAntigravityTranscript(req.GetDestinationPath(), sid, req.GetCwd(), req.GetRounds())
			if err != nil {
				return nil, err
			}
			return &acphostv1.AcpAdapterServiceExportExternalSessionResponse{
				ExportedSessionId: sid,
				ExportedPath:      dest,
				BytesWritten:      written,
			}, nil
		},
	}
}

func main() {
	if runRelayIfAsked() {
		return
	}
	spec := antigravityAdapterSpec(nil, nil)
	spec.OnStart = func(env plugin.RuntimeEnv) {
		if env.KernelURL != "" {
			webSearch = web_searchv1connect.NewWebSearchServiceClient(env.CapabilityClient("web.search"), env.KernelURL)
		}
	}
	adapterkit.RunAdapterPlugin(spec)
}
