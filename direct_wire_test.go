package main

import (
	"bytes"
	"compress/gzip"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"vantaloom.dev/sdk/go/llmwire"
)

func TestDirectWireRoundTrip(t *testing.T) {
	input := []byte(`{"stream":true,"model":"native","messages":[],"opaque":9007199254740993}`)
	var request bytes.Buffer
	gz := gzip.NewWriter(&request)
	gz.Write(input)
	gz.Close()
	for _, tc := range []struct {
		name, endpoint string
		status         int
	}{
		{"native", "/v1/chat/completions", 201},
		{"rejection", "/v1/chat/completions", 403},
		{"rate limit", "/v1/chat/completions", 429},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var encoded bytes.Buffer
			response := ": native comment\r\nid: 77\r\nretry: 2000\r\ndata: {\"choices\":[{\"delta\":{\"content\":\"hello\"},\"finish_reason\":\"stop\"}]}\r\n\r\ndata: [DONE]\r\n\r\n"
			if tc.status >= 400 {
				response = "raw rejection\n"
			}
			writer := gzip.NewWriter(&encoded)
			writer.Write([]byte(response))
			writer.Close()
			pair := []string{"one", "two"}
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				wire, _, err := llmwire.ReadRelayBody(w, req)
				if err != nil ||
					req.URL.RawQuery != "fixed=1&tag=%2f&tag=2" || req.Header.Get("User-Agent") != "client/native" ||
					!slices.Equal(req.Header.Values("X-Identity"), pair) ||
					!slices.Equal(req.Trailer.Values("X-Finish"), pair) || req.Header.Get("Content-Encoding") != "gzip" {
					t.Error("request metadata changed")
				}
				if !bytes.Equal(wire, request.Bytes()) {
					t.Error("native bytes changed")
				}
				w.Header()["X-Trace"] = pair
				w.Header().Set("Trailer", "X-Result")
				w.Header().Set("Content-Encoding", "gzip")
				w.Header().Set("Content-Type", "text/event-stream")
				if tc.status >= 400 {
					w.Header().Set("Content-Type", "text/plain")
				}
				w.WriteHeader(tc.status)
				w.Write(encoded.Bytes())
				w.Header()["X-Result"] = pair
			}))
			defer upstream.Close()
			target := upstream.URL + tc.endpoint + "?fixed=1"
			r := &directAgyRelay{rawBaseURL: target, client: llmwire.NewRelayClient(target, "direct")}
			relay := httptest.NewServer(http.HandlerFunc(r.handleChatCompletions))
			defer relay.Close()
			req, err := http.NewRequest("POST", relay.URL+"?tag=%2f&tag=2", bytes.NewReader(request.Bytes()))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("User-Agent", "client/native")
			req.Header.Set("Content-Encoding", "gzip")
			req.Header.Set("Accept-Encoding", "gzip")
			req.Header["X-Identity"] = pair
			req.ContentLength = -1
			req.Trailer = http.Header{"X-Finish": pair}
			resp, err := relay.Client().Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			body, err := io.ReadAll(resp.Body)
			if err != nil || resp.StatusCode != tc.status || !slices.Equal(resp.Header.Values("X-Trace"), pair) || !slices.Equal(resp.Trailer.Values("X-Result"), pair) {
				t.Fatalf("response metadata changed: %d, trailers %v, err %v", resp.StatusCode, resp.Trailer, err)
			}
			if resp.Header.Get("Content-Encoding") != "gzip" || !bytes.Equal(body, encoded.Bytes()) {
				t.Error("wire bytes changed")
			}
		})
	}
}
