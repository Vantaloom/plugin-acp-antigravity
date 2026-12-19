package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"vantaloom.dev/sdk/go/llmwire"
)

type agyRelayRetryState struct {
	count     int
	lastMsg   string
	updatedAt time.Time
}

type directAgyRelay struct {
	rawBaseURL string
	apiKey     string
	headers    map[string]string
	client     *http.Client
	ln         net.Listener
	srv        *http.Server

	retryMu              sync.Mutex
	retryWin             *agyRelayRetryState
	pendingStreamDropMsg string
	pendingStreamDropAt  time.Time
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
		client:     llmwire.UpstreamHTTPClientForTarget(trimmed, strings.TrimSpace(outboundProxyURL)),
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
	dst.Set("Content-Type", "application/json")
	if auth := strings.TrimSpace(inbound.Get("Authorization")); auth != "" && r.apiKey == "" {
		dst.Set("Authorization", auth)
	}
	if r.apiKey != "" {
		dst.Set("Authorization", "Bearer "+r.apiKey)
	}
	for k, vals := range inbound {
		lk := strings.ToLower(k)
		if lk == "host" || lk == "content-length" || lk == "accept-encoding" || lk == "connection" || lk == "authorization" {
			continue
		}
		if len(vals) > 0 {
			dst.Set(k, vals[0])
		}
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
	upReq, err := http.NewRequestWithContext(req.Context(), http.MethodGet, modelsURL, nil)
	if err != nil {
		writeAgyJSONErr(w, http.StatusBadRequest, err.Error())
		return
	}
	r.applyHeaders(upReq.Header, req.Header)
	upReq.Header.Set("Accept", "application/json")
	resp, doErr := r.client.Do(upReq)
	if doErr != nil {
		writeAgyJSONErr(w, http.StatusFailedDependency, "connection_failed: "+doErr.Error())
		return
	}
	defer resp.Body.Close()
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
}

func (r *directAgyRelay) handleChatCompletions(w http.ResponseWriter, req *http.Request) {
	if dropMsg := r.consumePendingStreamDrop(); dropMsg != "" {
		writeAgyJSONErr(w, http.StatusFailedDependency, dropMsg)
		return
	}
	rawBody, err := io.ReadAll(io.LimitReader(req.Body, 32<<20))
	if err != nil {
		writeAgyJSONErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if query, ok := agySearchQuery(rawBody); ok {
		// H11 (search_requests.go): agy's search_web, answered with real results instead of the model's.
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

	var reqObj map[string]any
	isStream := false
	injectedStreamOpts := false
	if json.Unmarshal(rawBody, &reqObj) == nil {
		isStream, _ = reqObj["stream"].(bool)
		if isStream {
			if _, hasSO := reqObj["stream_options"]; !hasSO {
				reqObj["stream_options"] = map[string]any{"include_usage": true}
				if patched, mErr := json.Marshal(reqObj); mErr == nil {
					rawBody = patched
					injectedStreamOpts = true
				}
			}
		}
	}

	var resp *http.Response
	for attempt := 0; attempt < 2; attempt++ {
		upReq, reqErr := http.NewRequestWithContext(req.Context(), http.MethodPost, chatURL, bytes.NewReader(rawBody))
		if reqErr != nil {
			writeAgyJSONErr(w, http.StatusBadRequest, reqErr.Error())
			return
		}
		r.applyHeaders(upReq.Header, req.Header)
		if isStream {
			upReq.Header.Set("Accept", "text/event-stream")
		}

		res, doErr := r.client.Do(upReq)
		if doErr != nil {
			r.resetRetryWin()
			writeAgyJSONErr(w, http.StatusFailedDependency, "connection_failed: "+doErr.Error())
			return
		}
		if res.StatusCode >= 200 && res.StatusCode < 300 {
			resp = res
			break
		}
		errBody := llmwire.ReadBoundedErrorBody(res.Body)
		_ = res.Body.Close()
		if attempt == 0 && injectedStreamOpts && (res.StatusCode == http.StatusBadRequest || res.StatusCode == http.StatusUnprocessableEntity) && strings.Contains(strings.ToLower(errBody), "stream_options") {
			delete(reqObj, "stream_options")
			if stripped, mErr := json.Marshal(reqObj); mErr == nil {
				rawBody = stripped
				injectedStreamOpts = false
				continue
			}
		}
		msg := fmt.Sprintf("HTTP %d from %s: %s", res.StatusCode, chatURL, strings.TrimSpace(errBody))
		if attempt == 0 && (res.StatusCode == http.StatusTooManyRequests || res.StatusCode == http.StatusBadGateway || res.StatusCode == http.StatusServiceUnavailable || res.StatusCode == http.StatusGatewayTimeout) {
			timer := time.NewTimer(350 * time.Millisecond)
			select {
			case <-req.Context().Done():
				timer.Stop()
				return
			case <-timer.C:
			}
			continue
		}
		// Return 424 carrying `HTTP <origCode>` so `agy acp` fails fast without a 25s multi-retry stall while `acp-host` preserves `origCode`!
		status := res.StatusCode
		if status == http.StatusTooManyRequests || (status >= 500 && status <= 599) {
			status = http.StatusFailedDependency
		}
		writeAgyJSONErr(w, status, msg)
		return
	}
	defer resp.Body.Close()
	r.resetRetryWin()

	isSSE := isStream && strings.Contains(strings.ToLower(resp.Header.Get("Content-Type")), "text/event-stream")
	if !isSSE {
		for k, vals := range resp.Header {
			for _, v := range vals {
				w.Header().Add(k, v)
			}
		}
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, resp.Body)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	flusher, _ := w.(http.Flusher)

	sawDone := false
	sawFinish := false
	sseErr := llmwire.ReadSSEStream(resp.Body, 0, func(ev string, data []byte) error {
		trimmed := bytes.TrimSpace(data)
		if bytes.Equal(trimmed, []byte("[DONE]")) {
			sawDone = true
		} else if bytes.Contains(trimmed, []byte(`"finish_reason":"`)) && !bytes.Contains(trimmed, []byte(`"finish_reason":null`)) {
			sawFinish = true
		}
		if ev != "" {
			_, _ = fmt.Fprintf(w, "event: %s\n", ev)
		}
		_, _ = fmt.Fprintf(w, "data: %s\n\n", string(data))
		if flusher != nil {
			flusher.Flush()
		}
		return nil
	})
	if sseErr != nil || (!sawDone && !sawFinish) {
		msg := "stream_truncated: upstream closed SSE stream before [DONE]"
		if sseErr != nil {
			msg = "stream_interrupted: " + sseErr.Error()
		}
		r.recordPendingStreamDrop(msg)
		payload, _ := json.Marshal(map[string]any{
			"error": map[string]any{
				"code":    "stream_truncated",
				"type":    "server_error",
				"message": msg,
			},
		})
		_, _ = fmt.Fprintf(w, "data: %s\n\n", string(payload))
		if flusher != nil {
			flusher.Flush()
		}
		// Abort the chunked HTTP stream without writing a clean `0\r\n\r\n` EOF trailer so `agy acp`
		// detects the mid-stream truncation; its immediate internal retry then receives 424 carrying `msg`!
		panic(http.ErrAbortHandler)
	}
}

func (r *directAgyRelay) recordPendingStreamDrop(msg string) {
	r.retryMu.Lock()
	r.pendingStreamDropMsg = msg
	r.pendingStreamDropAt = time.Now()
	r.retryMu.Unlock()
}

func (r *directAgyRelay) consumePendingStreamDrop() string {
	r.retryMu.Lock()
	defer r.retryMu.Unlock()
	if r.pendingStreamDropMsg == "" {
		return ""
	}
	msg := r.pendingStreamDropMsg
	at := r.pendingStreamDropAt
	r.pendingStreamDropMsg = ""
	r.pendingStreamDropAt = time.Time{}
	if time.Since(at) > 8*time.Second {
		return ""
	}
	return msg
}

func (r *directAgyRelay) resetRetryWin() {
	r.retryMu.Lock()
	r.retryWin = nil
	r.retryMu.Unlock()
}

func (r *directAgyRelay) boundRetryStatus(origStatus int, msg string) int {
	if origStatus == http.StatusTooManyRequests || (origStatus >= 500 && origStatus <= 599) {
		r.retryMu.Lock()
		defer r.retryMu.Unlock()
		now := time.Now()
		if r.retryWin == nil || now.Sub(r.retryWin.updatedAt) > 15*time.Second {
			r.retryWin = &agyRelayRetryState{}
		}
		r.retryWin.count++
		r.retryWin.lastMsg = msg
		r.retryWin.updatedAt = now
		if r.retryWin.count >= 3 {
			r.retryWin = nil
			return http.StatusFailedDependency
		}
		return origStatus
	}
	r.resetRetryWin()
	return origStatus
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
