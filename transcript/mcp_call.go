package transcript

import "strings"

// MCPCallTool is the one tool agy 1.6 reaches every MCP tool through: {ServerName, ToolName, Arguments}. Earlier
// versions offered each MCP tool under its own name, mcp_<server>_<tool>.
const MCPCallTool = "call_mcp_tool"

// MCPCall reads which MCP tool a call_mcp_tool call runs, named the way earlier versions named it, and its arguments.
func MCPCall(input map[string]any) (name string, args map[string]any, ok bool) {
	server, _ := input["ServerName"].(string)
	tool, _ := input["ToolName"].(string)
	if server, tool = strings.TrimSpace(server), strings.TrimSpace(tool); server == "" || tool == "" {
		return "", nil, false
	}
	args, _ = input["Arguments"].(map[string]any)
	if args == nil {
		args = map[string]any{}
	}
	return "mcp_" + server + "_" + tool, args, true
}
