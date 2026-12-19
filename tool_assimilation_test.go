package main

import (
	"context"
	"testing"

	"connectrpc.com/connect"

	acphostv1 "vantaloom.dev/proto/gen/vantaloom/plugins/acp_host/v1"
	"vantaloom.dev/sdk/go/acp/adapterkit"
	"vantaloom.dev/sdk/go/harness"
)

func TestAntigravityAdapterDeclaresNativeToolAssimilation(t *testing.T) {
	h := adapterkit.NewHandler(antigravityAdapterSpec(nil, nil))
	res, err := h.DescribeAdapter(context.Background(), connect.NewRequest(&acphostv1.DescribeAdapterRequest{}))
	if err != nil {
		t.Fatalf("DescribeAdapter: %v", err)
	}
	var rules []harness.ToolAssimilationRule
	for _, pr := range res.Msg.GetRuntime().GetToolAssimilationRules() {
		var disp harness.SubagentDispatchMode
		if pr.GetSubagentDispatch() == acphostv1.SubagentDispatchMode_SUBAGENT_DISPATCH_MODE_DETACHED {
			disp = harness.SubagentDispatchDetached
		}
		rules = append(rules, harness.ToolAssimilationRule{
			NativeNames:      pr.GetNativeNames(),
			FlowKind:         pr.GetFlowKind(),
			ActionLabel:      pr.GetActionLabel(),
			ACPKind:          pr.GetAcpKind(),
			CanonicalTool:    pr.GetCanonicalTool(),
			SubagentDispatch: disp,
		})
	}
	p := harness.NewToolAssimilationProfile(res.Msg.GetRuntime().GetMcpMountPrefixes(), rules)

	cases := []struct {
		tool     string
		wantKind string
		wantVerb string
		detached bool
	}{
		{"update_steps", "plan", "计划", false},
		{"ask_question", "plan-question", "提问", false},
		{"invoke_subagent", "subagent", "子代理", true},
		{"define_subagent", "subagent", "子代理", false},
		{"manage_subagents", "subagent", "子代理", false},
		{"swarm", "subagent", "编排", false},
		{"run_workflow", "subagent", "编排", false},
		{"read_file", "read", "读取", false},
		{"read_url_content", "read", "读取", false},
		{"list_resources", "read", "读取", false},
		{"find_by_name", "search", "搜索", false},
		{"grep_search", "search", "搜索", false},
		{"search_web", "search", "搜索", false},
		{"search_marketplace", "search", "搜索", false},
		{"write_file", "change", "编辑", false},
		{"edit_file", "change", "编辑", false},
		{"run_command", "tool", "运行", false},
		{"manage_task", "tool", "查看输出", false},
		{"schedule", "tool", "定时", false},
	}
	for _, tc := range cases {
		fk, al, _, _, _ := harness.ClassifyToolWithProfile(p, tc.tool, "", "")
		if fk != tc.wantKind || al != tc.wantVerb {
			t.Fatalf("%s: got %s/%s, want %s/%s", tc.tool, fk, al, tc.wantKind, tc.wantVerb)
		}
		if got := p.IsDetachedSubagentDispatch(tc.tool); got != tc.detached {
			t.Fatalf("%s: detached = %v, want %v", tc.tool, got, tc.detached)
		}
	}
}
