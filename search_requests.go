package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"connectrpc.com/connect"

	websearchv1 "vantaloom.dev/proto/gen/vantaloom/plugins/web_search/v1"
	"vantaloom.dev/proto/gen/vantaloom/plugins/web_search/v1/web_searchv1connect"
)

// Antigravity's search_web outside its own subscription (H11). agy cannot switch the tool off, and it does not search
// itself: it asks the model it is pointed at to "be a search engine" — a chat request with no tools whose system
// prompt starts with agySearchPromptPrefix and whose user message is the query (captured from agy 1.5 on 2026-12-11).
// A model without a search of its own makes the results up. So such a request is answered with the web search
// plugin's results instead:
//
//   - gateway: the gateway is told the prefix (searchRequestPrefixHeader on agy's gateway requests) and answers it;
//   - direct endpoint: this adapter's relay answers it (directAgyRelay.handleChatCompletions → answerSearchRequest).
//
// A failed search is an error agy reports to its model — never a made-up result.

const (
	agySearchPromptPrefix     = "You are a search engine bot."
	searchRequestPrefixHeader = "X-Vantaloom-Search-Request-Prefix"
)

// webSearch is the web search plugin (builtin.web-search), set when the plugin starts; nil without a kernel.
var webSearch web_searchv1connect.WebSearchServiceClient

// agySearchQuery is the query of an agy search request (see above).
func agySearchQuery(body []byte) (string, bool) {
	var req struct {
		Tools    []json.RawMessage `json:"tools"`
		Messages []struct {
			Role    string          `json:"role"`
			Content json.RawMessage `json:"content"`
		} `json:"messages"`
	}
	if json.Unmarshal(body, &req) != nil || len(req.Tools) > 0 || len(req.Messages) == 0 {
		return "", false
	}
	if req.Messages[0].Role != "system" || !strings.HasPrefix(strings.TrimSpace(chatContentText(req.Messages[0].Content)), agySearchPromptPrefix) {
		return "", false
	}
	for i := len(req.Messages) - 1; i > 0; i-- {
		if req.Messages[i].Role == "user" {
			q := strings.TrimSpace(chatContentText(req.Messages[i].Content))
			return q, q != ""
		}
	}
	return "", false
}

// chatContentText is a chat message's text: a string, or the text parts.
func chatContentText(raw json.RawMessage) string {
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return s
	}
	var parts []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	_ = json.Unmarshal(raw, &parts)
	var b strings.Builder
	for _, p := range parts {
		if p.Type == "text" {
			b.WriteString(p.Text)
		}
	}
	return b.String()
}

// answerSearchRequest answers an agy search request with the web search plugin's results, as a chat completion
// (streamed when asked).
func answerSearchRequest(w http.ResponseWriter, req *http.Request, query string, stream bool) {
	if webSearch == nil {
		writeAgyJSONErr(w, http.StatusBadRequest, "web search failed: the web search plugin is not reachable")
		return
	}
	res, err := webSearch.Search(req.Context(), connect.NewRequest(&websearchv1.SearchRequest{Query: query}))
	if err != nil {
		msg := err.Error()
		var ce *connect.Error
		if errors.As(err, &ce) {
			msg = ce.Message()
		}
		writeAgyJSONErr(w, http.StatusBadRequest, "web search failed: "+msg)
		return
	}
	text := res.Msg.GetText()
	if strings.TrimSpace(text) == "" {
		text = fmt.Sprintf("Web search for %q found no results.", query)
	}
	id := fmt.Sprintf("chatcmpl-vtl-search-%d", time.Now().UnixNano())
	created := time.Now().Unix()
	if !stream {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id": id, "object": "chat.completion", "created": created, "model": "web-search",
			"choices": []any{map[string]any{"index": 0, "message": map[string]any{"role": "assistant", "content": text}, "finish_reason": "stop"}},
			"usage":   map[string]any{"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0},
		})
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
	frame := func(choice map[string]any, usage any) {
		v := map[string]any{"id": id, "object": "chat.completion.chunk", "created": created, "model": "web-search", "choices": []any{choice}}
		if usage != nil {
			v["usage"] = usage
		}
		raw, _ := json.Marshal(v)
		_, _ = fmt.Fprintf(w, "data: %s\n\n", raw)
	}
	frame(map[string]any{"index": 0, "delta": map[string]any{"role": "assistant", "content": text}}, nil)
	frame(map[string]any{"index": 0, "delta": map[string]any{}, "finish_reason": "stop"},
		map[string]any{"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0})
	_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
	if f, ok := w.(http.Flusher); ok {
		f.Flush()
	}
}
