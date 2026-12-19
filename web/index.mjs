import {
  createAcpAgentPlugin,
  createLobeAgentBrandIcon,
  LobeBrandIcons,
} from "@vantaloom/plugin-sdk";

const AntigravityBrandIcon = createLobeAgentBrandIcon(
  LobeBrandIcons.Antigravity,
  "AntigravityBrandIcon"
);

function resolveAntigravityPoolEffort(modelId) {
  const mid = String(modelId || "").trim().toLowerCase();
  if (mid.includes("flash-lite")) {
    return { levels: [] };
  }
  return {
    levels: ["low", "medium", "high"],
    defaultLevel: "high",
  };
}

export default createAcpAgentPlugin({
  runtimeId: "antigravity",
  pluginId: "official.acp-antigravity",
  defaultName: "Antigravity",
  order: 19,
  description:
    "Antigravity ACP 独立适配器插件（official.acp-antigravity）：停用或卸载时同步撤下专属设置页、默认模型图标、三档子代理模型槽位与思考档位声明。",
  brandIcon: AntigravityBrandIcon,
  defaultModelIcon: LobeBrandIcons.Antigravity,
  supportsHostAutoMode: true,
  subagentModels: {
    mode: "tiers",
    tiers: ["flash_lite", "flash", "pro"],
    supportsInheritSwitch: false,
  },
  resolvePoolEffort: resolveAntigravityPoolEffort,
});
