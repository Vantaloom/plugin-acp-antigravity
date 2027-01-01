package main

import (
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"sort"
	"strings"
	"sync"

	"vantaloom.dev/sdk/go/llmwire"
)

type directAgyRelay struct {
	rawBaseURL string
	apiKey     string
	headers    map[string]string
	client     *http.Client
	ln         net.Listener
	srv        *http.Server
}

var (
	agyRelaysMu sync.Mutex
	agyRelays   = map[string]*directAgyRelay{}
)

func acquireDirectAgyRelay(rawBaseURL, apiKey string, headers map[string]string, outboundProxyURL string) (string, error) {
	trimmed := strings.TrimSpace(rawBaseURL)
	if trimmed == "" {
		return "", errors.New("antigravity DIRECT_ENDPOINT requires a non-empty direct_base_url")
	}
	var hdrPairs []string
	for k, v := range headers {
		hdrPairs = append(hdrPairs, k+"="+v)
	}
	sort.Strings(hdrPairs)
	cacheKey := strings.Join([]string{trimmed, strings.TrimSpace(apiKey), strings.Join(hdrPairs, "\x00"), strings.TrimSpace(outboundProxyURL)}, "|")

	agyRelaysMu.Lock()
	defer agyRelaysMu.Unlock()
	if existing, ok := agyRelays[cacheKey]; ok && existing.ln != nil {
		return existing.BaseURL(), nil
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	cpHdrs := make(map[string]string, len(headers))
	for k, v := range headers {
		cpHdrs[k] = v
	}
	r := &directAgyRelay{
		rawBaseURL: trimmed,
		apiKey:     strings.TrimSpace(apiKey),
		headers:    cpHdrs,
		client:     llmwire.NewRelayClient(trimmed, strings.TrimSpace(outboundProxyURL)),
		ln:         ln,
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/models", r.handleModels)
	mux.HandleFunc("/models", r.handleModels)
	mux.HandleFunc("/v1/chat/completions", r.handleChatCompletions)
	mux.HandleFunc("/chat/completions", r.handleChatCompletions)
	r.srv = &http.Server{Handler: mux}
	go func() {
		_ = r.srv.Serve(ln)
	}()
	agyRelays[cacheKey] = r
	return r.BaseURL(), nil
}

func (r *directAgyRelay) BaseURL() string {
	if r == nil || r.ln == nil {
		return ""
	}
	return "http://" + r.ln.Addr().String()
}

func (r *directAgyRelay) applyHeaders(dst http.Header, inbound http.Header) {
	// AGY's relay may be configured to use the client's endpoint credential.
	if r.apiKey == "" {
		if auth := strings.TrimSpace(inbound.Get("Authorization")); auth != "" {
			dst.Set("Authorization", auth)
		}
	} else {
		dst.Set("Authorization", "Bearer "+r.apiKey)
	}
	for k, v := range r.headers {
		if strings.TrimSpace(k) != "" {
			dst.Set(strings.TrimSpace(k), v)
		}
	}
}

func (r *directAgyRelay) handleModels(w http.ResponseWriter, req *http.Request) {
	modelsURL, _ := llmwire.NormalizeEndpointURL(r.rawBaseURL, "models")
	if strings.TrimSpace(modelsURL) == "" {
		writeAgyJSONErr(w, http.StatusBadRequest, "empty upstream models URL")
		return
	}
	r.forward(w, req, modelsURL, nil)
}

func (r *directAgyRelay) handleChatCompletions(w http.ResponseWriter, req *http.Request) {
	wire, rawBody, err := llmwire.ReadRelayBody(w, req)
	if err != nil && !errors.Is(err, llmwire.ErrRelayEncoding) {
		writeAgyJSONErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if query, ok := agySearchQuery(rawBody); ok {
		var probe struct {
			Stream bool `json:"stream"`
		}
		_ = json.Unmarshal(rawBody, &probe)
		answerSearchRequest(w, req, query, probe.Stream)
		return
	}
	chatURL, _ := llmwire.NormalizeEndpointURL(r.rawBaseURL, "openai-v1")
	if strings.TrimSpace(chatURL) == "" {
		writeAgyJSONErr(w, http.StatusBadRequest, "empty upstream chat/completions URL")
		return
	}
	r.forward(w, req, chatURL, wire)
}

func (r *directAgyRelay) forward(w http.ResponseWriter, req *http.Request, target string, body []byte) {
	upReq, err := llmwire.CaptureRelaySource(req).Request(req.Context(), req.Method, target, body, false)
	if err != nil {
		writeAgyJSONErr(w, http.StatusBadRequest, err.Error())
		return
	}
	r.applyHeaders(upReq.Header, req.Header)
	resp, err := r.client.Do(upReq)
	if err != nil {
		writeAgyJSONErr(w, http.StatusFailedDependency, "connection_failed: "+err.Error())
		return
	}
	defer resp.Body.Close()
	llmwire.RelayResponse(w, resp, nil)
}

func writeAgyJSONErr(w http.ResponseWriter, status int, msg string) {
	if status < 400 {
		status = http.StatusBadGateway
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"type": "error",
		"error": map[string]any{
			"message": msg,
			"type":    "api_error",
		},
	})
}
