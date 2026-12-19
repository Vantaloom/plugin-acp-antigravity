package main

// The user-level skills, rule files and MCP servers Antigravity reads. Outside the official subscription Vantaloom
// gives agy an isolated --gemini-dir and copies the user's GEMINI.md / AGENTS.md rule files into it read-only so user
// rules work across every track while OAuth tokens, skills and MCP servers stay isolated (H12).

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"

	acphostv1 "vantaloom.dev/proto/gen/vantaloom/plugins/acp_host/v1"
	"vantaloom.dev/sdk/go/acp/adapterkit"
)

func antigravityContextSources(resolveHome func() (string, error)) func(context.Context) ([]*acphostv1.AgentContextSource, error) {
	return func(context.Context) ([]*acphostv1.AgentContextSource, error) {
		home, err := resolveHome()
		if err != nil || strings.TrimSpace(home) == "" {
			return nil, fmt.Errorf("resolve home directory: %w", err)
		}
		gemini := filepath.Join(home, ".gemini")
		official := adapterkit.OfficialTrackOnly
		var out []*acphostv1.AgentContextSource
		// Primary writable user rule file (~/.gemini/GEMINI.md), copied read-only into isolated --gemini-dir launches.
		out = adapterkit.AppendSource(out, adapterkit.RuleFileSource(filepath.Join(gemini, "GEMINI.md"), "global", adapterkit.AllTrackModes))
		if ag := adapterkit.FileSource(adapterkit.SourceInstructions, filepath.Join(gemini, "AGENTS.md"), "global", adapterkit.AllTrackModes); ag != nil {
			ag.Writable = true
			out = append(out, ag)
		}
		out = append(out, adapterkit.ScanSkills(filepath.Join(gemini, "config", "skills"), "global", official)...)
		out = append(out, adapterkit.ScanSkills(filepath.Join(gemini, "antigravity-cli", "skills"), "global", official)...)
		out = append(out, adapterkit.ScanSkills(filepath.Join(home, ".agents", "skills"), "global", adapterkit.AllTrackModes)...)

		seenMCP := map[string]bool{}
		for _, cfgPath := range []string{
			filepath.Join(gemini, "config", "mcp_config.json"),
			filepath.Join(gemini, "antigravity", "mcp_config.json"),
		} {
			servers, err := antigravityMcpServers(cfgPath)
			if err != nil {
				// Fault isolation (P0-01): record broken MCP config as a diagnostic source without losing healthy rules/skills.
				out = append(out, &acphostv1.AgentContextSource{
					Kind:   adapterkit.SourceMCP,
					Name:   filepath.Base(cfgPath),
					Path:   cfgPath,
					Scope:  "global",
					Detail: err.Error(),
					Status: "error",
					Modes:  slices.Clone(adapterkit.OfficialTrackOnly),
					Exists: true,
				})
				continue
			}
			for _, s := range servers {
				if !seenMCP[s.GetName()] {
					seenMCP[s.GetName()] = true
					out = append(out, s)
				}
			}
		}
		return out, nil
	}
}

// antigravityMcpServers lists mcp_config.json's `mcpServers` with secret-scrubbed structured declarations (H12).
func antigravityMcpServers(configFile string) ([]*acphostv1.AgentContextSource, error) {
	raw, err := os.ReadFile(configFile)
	if errors.Is(err, fs.ErrNotExist) || (err == nil && len(strings.TrimSpace(string(raw))) == 0) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", configFile, err)
	}
	var cfg struct {
		McpServers map[string]struct {
			Type      string            `json:"type"`
			Command   string            `json:"command"`
			Args      []string          `json:"args"`
			Env       map[string]string `json:"env"`
			URL       string            `json:"url"`
			ServerURL string            `json:"serverUrl"`
			HTTPURL   string            `json:"httpUrl"`
			Headers   map[string]string `json:"headers"`
			Disabled  bool              `json:"disabled"`
			Enabled   *bool             `json:"enabled"`
		} `json:"mcpServers"`
	}
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return nil, fmt.Errorf("parse %s: %w", configFile, err)
	}
	names := make([]string, 0, len(cfg.McpServers))
	for n := range cfg.McpServers {
		names = append(names, n)
	}
	slices.Sort(names)
	out := make([]*acphostv1.AgentContextSource, 0, len(names))
	for _, n := range names {
		d := cfg.McpServers[n]
		disabled := d.Disabled || (d.Enabled != nil && !*d.Enabled)
		var decl *acphostv1.AgentContextMcpDecl
		detail := strings.TrimSpace(d.Command)
		addr := adapterkit.FirstNonEmpty(d.ServerURL, d.URL, d.HTTPURL)
		if detail != "" {
			safeEnv, secretEnv := adapterkit.ScrubMCPVariables(d.Env)
			decl = &acphostv1.AgentContextMcpDecl{
				Transport:        "stdio",
				Command:          detail,
				Args:             slices.Clone(d.Args),
				SafeEnv:          safeEnv,
				SecretEnvKeys:    secretEnv,
				DisabledInSource: disabled,
			}
		} else if addr != "" {
			detail = adapterkit.MCPAddressForDisplay(addr)
			transport := "http"
			if strings.EqualFold(strings.TrimSpace(d.Type), "sse") {
				transport = "unsupported_sse"
			}
			safeHdrs, secretHdrs := adapterkit.ScrubMCPVariables(d.Headers)
			decl = &acphostv1.AgentContextMcpDecl{
				Transport:        transport,
				Url:              addr,
				SafeHeaders:      safeHdrs,
				SecretHeaderKeys: secretHdrs,
				DisabledInSource: disabled,
			}
		}
		if decl == nil {
			continue
		}
		s := &acphostv1.AgentContextSource{
			Kind: adapterkit.SourceMCP, Name: n, Path: configFile, Scope: "global", Detail: detail,
			Modes: slices.Clone(adapterkit.OfficialTrackOnly), Exists: true, Mcp: decl,
		}
		if disabled {
			s.Status = "disabled"
		}
		out = append(out, s)
	}
	return out, nil
}
