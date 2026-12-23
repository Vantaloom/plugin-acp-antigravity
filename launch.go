package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"

	"connectrpc.com/connect"

	"vantaloom.dev/plugins/acp-antigravity/relay"
	acphostv1 "vantaloom.dev/proto/gen/vantaloom/plugins/acp_host/v1"
	"vantaloom.dev/sdk/go/acp"
	"vantaloom.dev/sdk/go/acp/adapterkit"
	"vantaloom.dev/sdk/go/llmwire"
)

func newAgySessionToken() (string, error) {
	var raw [8]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("generate session token: %w", err)
	}
	return "sess-" + hex.EncodeToString(raw[:]), nil
}

func isAntigravityTurboMode(modeID string) bool {
	switch strings.ToLower(strings.TrimSpace(modeID)) {
	case "unrestricted", "turbo", "bypasspermissions", "bypass-permissions", "danger", "bypass", "yolo", "full-auto":
		return true
	default:
		return false
	}
}

func sanitizeCustomHeaders(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		ck := strings.TrimSpace(k)
		if ck != "" {
			out[ck] = v
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

var vantaloomToolsAgyHasNatively = []string{
	"vantaloom_read_file",
	"vantaloom_write_file",
	"vantaloom_edit_file",
	"vantaloom_exec",
	"vantaloom_process_output",
	"vantaloom_process_input",
	"vantaloom_process_kill",
}

func conversationModelSet(req *acphostv1.PrepareLaunchRequest) map[string]bool {
	if !req.GetConversationModelsRestricted() {
		return nil
	}
	out := map[string]bool{}
	for _, id := range req.GetConversationModelIds() {
		if id = strings.TrimSpace(id); id != "" {
			out[id] = true
		}
	}
	return out
}

// gatewaySmallestWindow: the gateway's model list for agy never tells a smaller window than this.
const gatewaySmallestWindow = 128000

// compactAtFor is where agy has to compact a conversation on a model with a smaller window than the gateway's list
// tells, 0 = where agy does by itself.
func compactAtFor(req *acphostv1.PrepareLaunchRequest) int {
	for _, m := range req.GetConversationModels() {
		if window := m.GetContextWindow(); m.GetId() == req.GetModelId() && window > 0 && window < gatewaySmallestWindow {
			return relay.CompactAt(int(window))
		}
	}
	return 0
}

// smallWindows: the conversation's models whose window the gateway's list does not tell agy, under every id agy may give
// them (the gateway names a model without its channel when only one has it).
func smallWindows(req *acphostv1.PrepareLaunchRequest) map[string]uint64 {
	out := map[string]uint64{}
	for _, m := range req.GetConversationModels() {
		if window := m.GetContextWindow(); window > 0 && window < gatewaySmallestWindow {
			out[m.GetId()] = window
			if _, model, ok := strings.Cut(m.GetId(), "::"); ok {
				out[model] = window
			}
		}
	}
	return out
}

func customizeAntigravityLaunch(resolveHome func() (string, error)) func(context.Context, *acphostv1.PrepareLaunchRequest, *adapterkit.LaunchDraft) error {
	return func(_ context.Context, req *acphostv1.PrepareLaunchRequest, draft *adapterkit.LaunchDraft) error {
		draft.ErrorReplyMarker = "⚠ "
		draft.Env = append(draft.Env, "AGY_CLI_DISABLE_AUTO_UPDATE=true")
		if ca := resolveAntigravityLinuxCABundle(runtime.GOOS, os.Getenv, func(p string) bool {
			st, err := os.Stat(p)
			return err == nil && !st.IsDir()
		}); ca != "" {
			draft.Env = append(draft.Env, "SSL_CERT_FILE="+ca)
		}
		base := strings.ToLower(filepath.Base(draft.ExecutablePath))
		isAgyCLI := !strings.Contains(base, "acp_server")
		prefix := []string{}
		if isAgyCLI {
			prefix = append(prefix, "acp", "--stdio", "--disable-telemetry")
			if isAntigravityTurboMode(req.GetModeId()) {
				prefix = append(prefix, "--dangerously-skip-permissions")
			}
			if len(req.GetWorkspaceRoots()) > 1 {
				for _, extraRoot := range req.GetWorkspaceRoots()[1:] {
					if trimmed := strings.TrimSpace(extraRoot); trimmed != "" {
						prefix = append(prefix, "--add-dir", trimmed)
					}
				}
			}
		}
		if eff := strings.TrimSpace(req.GetEffort()); eff != "" && eff != "default" {
			draft.SessionNewMeta["effort"] = eff
		}

		// Tier 1: Official Google Subscription
		if draft.EffectiveTrackMode == acphostv1.AgentTrackMode_AGENT_TRACK_MODE_OFFICIAL_SUBSCRIPTION {
			draft.OmitMcpInSessionNew = false
			draft.MountExtraTools = []string{pluginWebReadTool}
			skillsDir, err := materializeAgySkillsDir(req, draft)
			if err != nil {
				return err
			}
			if skillsDir != "" && isAgyCLI {
				prefix = append(prefix, "--add-dir", skillsDir)
			}
			draft.Args = append(prefix, draft.Args...)
			if realUserHome, hErr := resolveHome(); hErr == nil && strings.TrimSpace(realUserHome) != "" {
				_, appDataDir := relay.DataDirs(realUserHome, draft.Args)
				draft.NativeDirs = append(draft.NativeDirs, &acphostv1.AcpNativeDirSpec{
					Path:     filepath.Join(appDataDir, "brain", acp.NativeDirACPSessionIDPlaceholder),
					Label:    "Antigravity · brain",
					ReadOnly: true,
				})
			}
			return launchThroughRelay(draft)
		}

		// Tier 2 (`DIRECT_ENDPOINT`) or Tier 3 (`CUSTOM_GATEWAY`)
		if strings.TrimSpace(req.GetRuntimeDataDir()) == "" {
			return connect.NewError(connect.CodeInvalidArgument, errors.New("runtime_data_dir is required"))
		}
		realUserHome, err := resolveHome()
		if err != nil || strings.TrimSpace(realUserHome) == "" {
			return connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf("resolve user home directory: %w", err))
		}
		sessionToken, err := newAgySessionToken()
		if err != nil {
			return connect.NewError(connect.CodeInternal, err)
		}

		// One folder per launch under the user's home (isolated_home.go); agy creates its app data folder itself.
		iso := isolatedAgyHome(realUserHome, sessionToken)
		sessionRoot, ephGeminiDir := iso.root, iso.geminiDir
		if err := os.MkdirAll(filepath.Join(ephGeminiDir, "config"), 0o700); err != nil {
			return fmt.Errorf("create ephemeral antigravity gemini dir: %w", err)
		}
		for _, ruleFile := range []string{"GEMINI.md", "AGENTS.md"} {
			if err := adapterkit.CopyUserFileIfPresent(filepath.Join(realUserHome, ".gemini", ruleFile), filepath.Join(ephGeminiDir, ruleFile)); err != nil {
				_ = os.RemoveAll(sessionRoot)
				return fmt.Errorf("bring the user's %s into the isolated gemini dir: %w", ruleFile, err)
			}
		}
		launchOK := false
		defer func() {
			if !launchOK {
				_ = os.RemoveAll(sessionRoot)
			}
		}()
		draft.EphemeralCleanupPaths = append(draft.EphemeralCleanupPaths, sessionRoot)
		prefix = append(prefix, iso.args()...)

		var gwURL, gwKey string
		var gwHeaders map[string]string
		modelsBlock := map[string]any{}
		reqModel := strings.TrimSpace(req.GetModelId())
		if draft.EffectiveTrackMode == acphostv1.AgentTrackMode_AGENT_TRACK_MODE_DIRECT_ENDPOINT {
			if idx := strings.Index(reqModel, "::"); idx >= 0 && idx+2 < len(reqModel) {
				reqModel = reqModel[idx+2:]
			}
		}
		if reqModel != "" && reqModel != "default" {
			modelsBlock["defaultModelId"] = reqModel
		}

		if draft.EffectiveTrackMode == acphostv1.AgentTrackMode_AGENT_TRACK_MODE_DIRECT_ENDPOINT {
			normDirect := llmwire.NormalizeCLIBaseURL(req.GetDirectBaseUrl(), llmwire.CLIURLHostRoot)
			if normDirect == "" {
				return connect.NewError(connect.CodeInvalidArgument, errors.New("antigravity DIRECT_ENDPOINT requires a non-empty direct_base_url"))
			}
			gwKey = strings.TrimSpace(req.GetDirectApiKey())
			gwHeaders = sanitizeCustomHeaders(req.GetDirectHeaders())
			relayURL, rErr := acquireDirectAgyRelay(req.GetDirectBaseUrl(), gwKey, gwHeaders, req.GetOutboundProxyUrl())
			if rErr != nil {
				return connect.NewError(connect.CodeInternal, fmt.Errorf("start antigravity direct endpoint proxy: %w", rErr))
			}
			gwURL = relayURL

			var list []map[string]any
			seenModels := make(map[string]bool)
			if reqModel != "" && reqModel != "default" {
				seenModels[reqModel] = true
				list = append(list, map[string]any{
					"modelId":          reqModel,
					"displayName":      reqModel,
					"maxTokens":        200000,
					"maxOutputTokens":  16384,
					"supportsThinking": true,
				})
			}
			convOnly := conversationModelSet(req)
			if convOnly != nil {
				draft.ConversationModelsBaked = true
			}
			if ov := req.GetUserOverride(); ov != nil && len(ov.GetDirectModels()) > 0 {
				for _, m := range ov.GetDirectModels() {
					if len(list) >= 32 {
						break
					}
					mid := strings.TrimSpace(m.GetId())
					if convOnly != nil && !convOnly[mid] {
						continue
					}
					if mid != "" && !seenModels[mid] {
						seenModels[mid] = true
						list = append(list, map[string]any{
							"modelId":          mid,
							"displayName":      adapterkit.FirstNonEmpty(m.GetLabel(), mid),
							"maxTokens":        200000,
							"maxOutputTokens":  16384,
							"supportsThinking": true,
						})
					}
				}
			}
			if len(list) > 0 {
				modelsBlock["list"] = list
			}
		} else {
			gwURL = llmwire.NormalizeCLIBaseURL(req.GetGatewayBaseUrl(), llmwire.CLIURLHostRoot)
			if gwURL == "" {
				return connect.NewError(connect.CodeInvalidArgument, errors.New("antigravity CUSTOM_GATEWAY requires a non-empty gateway_base_url"))
			}
			gwKey = "vantaloom-local"
			gwHeaders = map[string]string{searchRequestPrefixHeader: agySearchPromptPrefix}
			listSrc := gwURL + "/v1/models?format=antigravity"
			if reqModel != "" && reqModel != "default" {
				listSrc += "&prefer=" + url.QueryEscape(reqModel)
			}
			if req.GetConversationModelsRestricted() {
				listSrc += "&only=" + url.QueryEscape(strings.Join(req.GetConversationModelIds(), ","))
				draft.ConversationModelsBaked = true
			}
			applyAgySubagentTiers(req, draft)
			if at := compactAtFor(req); at > 0 {
				draft.Env = append(draft.Env, fmt.Sprintf("%s=%d", relay.EnvCompactAt, at))
			}
			if small := smallWindows(req); len(small) > 0 {
				raw, _ := json.Marshal(small)
				draft.Env = append(draft.Env, relay.EnvSmallWindows+"="+string(raw))
			}
			modelsBlock["listSource"] = listSrc
		}

		gwMap := map[string]any{
			"enabled":      true,
			"url":          gwURL,
			"wireProtocol": "openai",
		}
		if gwKey != "" {
			gwMap["apiKey"] = gwKey
		}
		if len(gwHeaders) > 0 {
			gwMap["headers"] = gwHeaders
		}
		cfgDoc := map[string]any{
			"gateway": gwMap,
		}
		if len(modelsBlock) > 0 {
			cfgDoc["models"] = modelsBlock
		}
		rawCfg, err := json.MarshalIndent(cfgDoc, "", "  ")
		if err != nil {
			return fmt.Errorf("marshal antigravity config.json: %w", err)
		}
		if err := adapterkit.WritePrivateFile(filepath.Join(ephGeminiDir, "config", "config.json"), rawCfg); err != nil {
			return fmt.Errorf("write antigravity config.json: %w", err)
		}

		draft.Env = append(draft.Env,
			"AGY_LLM_GATEWAY_ENABLED=true",
			"AGY_LLM_GATEWAY_URL="+gwURL,
			"AGY_LLM_GATEWAY_WIRE_PROTOCOL=openai",
		)
		if gwKey != "" {
			draft.Env = append(draft.Env, "AGY_LLM_GATEWAY_API_KEY="+gwKey)
		}
		if len(gwHeaders) > 0 {
			rawHdrs, err := json.Marshal(gwHeaders)
			if err != nil {
				return fmt.Errorf("marshal antigravity gateway headers: %w", err)
			}
			draft.Env = append(draft.Env, "AGY_LLM_GATEWAY_HEADERS="+string(rawHdrs))
		}

		if draft.EffectiveTrackMode == acphostv1.AgentTrackMode_AGENT_TRACK_MODE_DIRECT_ENDPOINT {
			draft.OmitMcpInSessionNew = false
			draft.CrossAgentToolsOnly = true
			draft.MountExtraTools = []string{pluginWebReadTool}
		} else if draft.EffectiveTrackMode == acphostv1.AgentTrackMode_AGENT_TRACK_MODE_CUSTOM_GATEWAY {
			draft.OmitMcpInSessionNew = false
			draft.MountOmitTools = append(slices.Clone(vantaloomToolsAgyHasNatively), pluginWebSearchTool)
		}

		draft.Args = append(prefix, draft.Args...)
		_, appDataDir := relay.DataDirs(realUserHome, draft.Args)
		draft.NativeDirs = append(draft.NativeDirs, &acphostv1.AcpNativeDirSpec{
			Path:     filepath.Join(appDataDir, "brain", acp.NativeDirACPSessionIDPlaceholder),
			Label:    "Antigravity · brain",
			ReadOnly: false,
		})
		if err := launchThroughRelay(draft); err != nil {
			return err
		}
		launchOK = true
		return nil
	}
}
