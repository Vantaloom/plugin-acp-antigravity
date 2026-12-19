package main

// Who searches the web and reads pages for Antigravity, per connection mode (H11,
// docs/research/v3-roadmap-2026-12/H-batch-2026-12-11-should.md). agy has search_web and no page reader.
//
//   - official subscription: its own search_web (Google's); the web search plugin's reader is mounted;
//   - gateway / direct endpoint: search_web stays — agy cannot switch it off — and is answered with the plugin's
//     results (search_requests.go), so the plugin's search tool is not mounted too; the reader is.

const (
	pluginWebSearchTool = "vantaloom_web_search"
	pluginWebReadTool   = "vantaloom_web_read"
)
