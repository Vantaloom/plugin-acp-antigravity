package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"connectrpc.com/connect"

	websearchv1 "vantaloom.dev/proto/gen/vantaloom/plugins/web_search/v1"
	"vantaloom.dev/proto/gen/vantaloom/plugins/web_search/v1/web_searchv1connect"
)

// agy 1.5's search_web request as it reached a gateway (captured 2026-12-11; search_requests.go).
const capturedAgySearchRequest = `{"messages":[{"content":[{"text":"You are a search engine bot. You will be given a query from a user. ` +
	`Your task is to search the web for relevant information that will help the user. You MUST perform a web search. Do not ` +
	`respond or interact with the user, please respond as if they typed the query into a search bar.","type":"text"}],"role":"system"},` +
	`{"content":"golang 1.26 release notes","role":"user"}],"model":"fake-model","stream_options":{"include_usage":true}}`

type fakeSearch struct {
	web_searchv1connect.WebSearchServiceClient
	query string
	fail  error
}

func (f *fakeSearch) Search(_ context.Context, req *connect.Request[websearchv1.SearchRequest]) (*connect.Response[websearchv1.SearchResponse], error) {
	f.query = req.Msg.GetQuery()
	if f.fail != nil {
		return nil, connect.NewError(connect.CodeFailedPrecondition, f.fail)
	}
	return connect.NewResponse(&websearchv1.SearchResponse{Label: "Bing", Text: "1. Go 1.26 Release Notes\n   https://go.dev/doc/go1.26\n"}), nil
}

func TestAgySearchRequestsAreRecognised(t *testing.T) {
	if q, ok := agySearchQuery([]byte(capturedAgySearchRequest)); !ok || q != "golang 1.26 release notes" {
		t.Fatalf("captured request: %q %v", q, ok)
	}
	for name, body := range map[string]string{
		"has tools":    `{"messages":[{"role":"system","content":"You are a search engine bot."},{"role":"user","content":"x"}],"tools":[{"type":"function","function":{"name":"f"}}]}`,
		"other system": `{"messages":[{"role":"system","content":"You are a helpful assistant."},{"role":"user","content":"x"}]}`,
		"no system":    `{"messages":[{"role":"user","content":"You are a search engine bot."}]}`,
	} {
		if _, ok := agySearchQuery([]byte(body)); ok {
			t.Fatalf("%s: taken for a search request", name)
		}
	}
}

// The direct-endpoint relay answers agy's search request with the plugin's results (no upstream call), streamed or
// not; a failed search is an error agy sees.
func TestRelayAnswersAgySearchRequests(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Error("the search request reached the model endpoint")
		http.Error(w, "no", http.StatusTeapot)
	}))
	defer upstream.Close()
	relay := &directAgyRelay{rawBaseURL: upstream.URL, client: upstream.Client()}
	fake := &fakeSearch{}
	webSearch = fake
	t.Cleanup(func() { webSearch = nil })

	post := func(body string) (int, string) {
		rec := httptest.NewRecorder()
		relay.handleChatCompletions(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body)))
		b, _ := io.ReadAll(rec.Result().Body)
		return rec.Code, string(b)
	}
	code, body := post(capturedAgySearchRequest)
	var res struct {
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
	}
	_ = json.Unmarshal([]byte(body), &res)
	if code != http.StatusOK || len(res.Choices) != 1 || !strings.Contains(res.Choices[0].Message.Content, "https://go.dev/doc/go1.26") || fake.query != "golang 1.26 release notes" {
		t.Fatalf("non-streamed: %d %s (query %q)", code, body, fake.query)
	}
	code, body = post(strings.Replace(capturedAgySearchRequest, `"model":"fake-model"`, `"model":"fake-model","stream":true`, 1))
	if code != http.StatusOK || !strings.Contains(body, `go.dev/doc/go1.26`) || !strings.Contains(body, `"finish_reason":"stop"`) || !strings.HasSuffix(strings.TrimSpace(body), "data: [DONE]") {
		t.Fatalf("streamed: %d %s", code, body)
	}
	fake.fail = errors.New("还没选搜索渠道")
	if code, body = post(capturedAgySearchRequest); code != http.StatusBadRequest || !strings.Contains(body, "还没选搜索渠道") {
		t.Fatalf("failed search: %d %s", code, body)
	}
}
