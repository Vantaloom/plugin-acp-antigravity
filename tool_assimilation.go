package main

import acphostv1 "vantaloom.dev/proto/gen/vantaloom/plugins/acp_host/v1"

var antigravityMCPMountPrefixes = []string{
	"mcp_vantaloom-harness_",
	"mcp_vantaloom_harness_",
	"mcp_vantaloom_",
}

var antigravityToolAssimilationRules = []*acphostv1.NativeToolAssimilationRule{
	{
		NativeNames:   []string{"update_steps"},
		FlowKind:      "plan",
		ActionLabel:   "计划",
		AcpKind:       "think",
		CanonicalTool: "vantaloom_plan",
	},
	{
		NativeNames: []string{"ask_question"},
		FlowKind:    "plan-question",
		ActionLabel: "提问",
		AcpKind:     "think",
	},
	{
		NativeNames:      []string{"invoke_subagent"},
		FlowKind:         "subagent",
		ActionLabel:      "子代理",
		AcpKind:          "think",
		SubagentDispatch: acphostv1.SubagentDispatchMode_SUBAGENT_DISPATCH_MODE_DETACHED,
	},
	{
		NativeNames: []string{"define_subagent", "send_message"},
		FlowKind:    "subagent",
		ActionLabel: "子代理",
		AcpKind:     "think",
	},
	{
		// manage_subagents {Action: list | kill | kill_all}: which one is in its argument (L81).
		NativeNames: []string{"manage_subagents"},
		FlowKind:    "subagent",
		ActionLabel: "子代理",
		AcpKind:     "think",
		Trait:       acphostv1.NativeToolTrait_NATIVE_TOOL_TRAIT_ACTION_ARG,
	},
	{
		// swarm / run_workflow run several agents or a saved workflow: orchestration, not guessed as one dispatch.
		NativeNames: []string{"swarm", "run_workflow"},
		FlowKind:    "subagent",
		ActionLabel: "编排",
		AcpKind:     "think",
	},
	{
		// manage_task {action: list | status | kill, task id}: the background commands run_command moved off (L81);
		// before this rule its "Run manage_task" title made it a fake command card.
		NativeNames:   []string{"manage_task"},
		FlowKind:      "tool",
		ActionLabel:   "查看输出",
		AcpKind:       "execute",
		CanonicalTool: "vantaloom_process_output",
		Trait:         acphostv1.NativeToolTrait_NATIVE_TOOL_TRAIT_ACTION_ARG,
	},
	{
		// schedule: a timed follow-up (as Claude Code's ScheduleWakeup / Cron): the wait row, titled by agy's summary.
		NativeNames:   []string{"schedule"},
		FlowKind:      "tool",
		ActionLabel:   "定时",
		AcpKind:       "other",
		CanonicalTool: "vantaloom_wait",
	},
	{
		NativeNames:   []string{"browser"},
		FlowKind:      "browser",
		ActionLabel:   "浏览",
		AcpKind:       "fetch",
		CanonicalTool: "vantaloom_browser",
	},
	{
		NativeNames:   []string{"list_dir", "list_directory", "listdir", "read_dir", "tree"},
		FlowKind:      "read",
		ActionLabel:   "探索",
		AcpKind:       "read",
		CanonicalTool: "vantaloom_glob",
	},
	{
		NativeNames:   []string{"read_file", "view_file", "read_url_content"},
		FlowKind:      "read",
		ActionLabel:   "读取",
		AcpKind:       "read",
		CanonicalTool: "vantaloom_read_file",
	},
	{
		NativeNames: []string{"read_resource", "list_resources"},
		FlowKind:    "read",
		ActionLabel: "读取",
		AcpKind:     "read",
		Trait:       acphostv1.NativeToolTrait_NATIVE_TOOL_TRAIT_MCP_RESOURCE,
	},
	{
		NativeNames:   []string{"find_by_name"},
		FlowKind:      "search",
		ActionLabel:   "搜索",
		AcpKind:       "search",
		CanonicalTool: "vantaloom_glob",
	},
	{
		NativeNames:   []string{"grep_search", "code_search"},
		FlowKind:      "search",
		ActionLabel:   "搜索",
		AcpKind:       "search",
		CanonicalTool: "vantaloom_grep",
	},
	{
		NativeNames:   []string{"search_web"},
		FlowKind:      "search",
		ActionLabel:   "搜索",
		AcpKind:       "search",
		CanonicalTool: "vantaloom_grep",
		Trait:         acphostv1.NativeToolTrait_NATIVE_TOOL_TRAIT_WEB_SEARCH,
	},
	{
		NativeNames:   []string{"search_marketplace"},
		FlowKind:      "search",
		ActionLabel:   "搜索",
		AcpKind:       "search",
		CanonicalTool: "vantaloom_grep",
		Trait:         acphostv1.NativeToolTrait_NATIVE_TOOL_TRAIT_TOOL_CATALOG_SEARCH,
	},
	{
		NativeNames:   []string{"write_file", "create_file"},
		FlowKind:      "change",
		ActionLabel:   "编辑",
		AcpKind:       "edit",
		CanonicalTool: "vantaloom_write_file",
	},
	{
		NativeNames:   []string{"edit_file", "multi_edit"},
		FlowKind:      "change",
		ActionLabel:   "编辑",
		AcpKind:       "edit",
		CanonicalTool: "vantaloom_edit_file",
	},
	{
		NativeNames:   []string{"run_command", "execute_command", "run_shell_command"},
		FlowKind:      "tool",
		ActionLabel:   "运行",
		AcpKind:       "execute",
		CanonicalTool: "vantaloom_exec",
	},
}
