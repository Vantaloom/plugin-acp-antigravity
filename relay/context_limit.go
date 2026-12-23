package relay

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"vantaloom.dev/sdk/go/acp"
	"vantaloom.dev/sdk/go/fsutil"
	"vantaloom.dev/sdk/go/proc"
)

// agy compacts a conversation by the window its model list gives the model. When the model takes less than that (a
// direct endpoint does not tell its windows, a gateway may not know one), agy runs into the endpoint's limit and stays
// there: every further message fails, /compact too, which sends the same conversation. An agy started with the right
// window shortens it and goes on. So the limit the endpoint names in its refusal goes into the model list of this
// launch, and the next request starts agy again on the same session.

const (
	smallestLimit = 16000 // agy's own prompt and tools take about 10k
	agyQuitWait   = 10 * time.Second
	// EnvCompactAt: the size at which agy compacts. By itself it does so 40,000 tokens before the window's end, which
	// leaves a small window next to nothing.
	EnvCompactAt = "AGY_CLI_AUTO_COMPACT_OVERRIDE"
	// EnvSmallWindows: model id -> window (JSON), for the models whose window is smaller than agy was told.
	EnvSmallWindows = "VTL_AGY_SMALL_WINDOWS"
)

// CompactAt is where a conversation is compacted in a window too small for agy's own reserve. The rest is for the
// answer (lowerModelWindow keeps it below a quarter of the window).
func CompactAt(window int) int { return window / 4 * 3 }

var contextLimitRes = []*regexp.Regexp{
	regexp.MustCompile(`(?i)maximum context length (?:is|of) (\d+)`),
	regexp.MustCompile(`(?i)prompt is too long: \d+ tokens > (\d+)`),
	regexp.MustCompile(`(?i)maximum number of tokens allowed \(?(\d+)`),
}

// namedLimit is the window an error of agy's names, 0 for anything else.
func namedLimit(text string) int {
	text, isError := strings.CutPrefix(strings.TrimSpace(text), "⚠ ")
	if !isError {
		return 0
	}
	for _, re := range contextLimitRes {
		if m := re.FindStringSubmatch(text); m != nil {
			n, _ := strconv.Atoi(m[1])
			return n
		}
	}
	return 0
}

// withRealWindow puts the model's own window into a usage_update that has the one agy was told.
func (r *Relay) withRealWindow(line []byte) []byte {
	if len(r.smallWindows) == 0 || !bytes.Contains(line, []byte(`"usage_update"`)) {
		return line
	}
	msg, ok := decodeMessage(line)
	if !ok {
		return line
	}
	params, _ := msg["params"].(map[string]any)
	update, _ := params["update"].(map[string]any)
	sessionID, _ := params["sessionId"].(string)
	c := r.conv.get(sessionID)
	if c == nil || update["sessionUpdate"] != "usage_update" {
		return line
	}
	c.mu.Lock()
	window := r.smallWindows[c.model]
	c.mu.Unlock()
	told, _ := update["size"].(json.Number)
	if size, err := told.Int64(); window == 0 || err != nil || uint64(size) <= window {
		return line
	}
	update["size"] = window
	return encodeMessage(msg, line)
}

// learnLimit writes the window the turn ran into where agy reads it, for the next start.
func (r *Relay) learnLimit(c *conversation) {
	c.mu.Lock()
	limit, model := c.limit, c.model
	c.limit = 0
	c.mu.Unlock()
	r.refl.mu.Lock()
	canResume := r.refl.resumeCap
	r.refl.mu.Unlock()
	if limit < smallestLimit || model == "" || r.modelConfig == "" || r.startAgy == nil || !canResume {
		return
	}
	lowered, err := lowerModelWindow(r.modelConfig, model, limit)
	if err != nil {
		log.Printf("[acp-antigravity] the window of %s is %d tokens, but agy's model list could not be changed: %v", model, limit, err)
		return
	}
	if !lowered {
		return
	}
	r.compactAt.Store(int64(CompactAt(limit)))
	r.outdated.Store(true)
	r.emitUpdate(c.session(), map[string]any{
		"sessionUpdate": "agent_message_chunk",
		"content":       acp.TextBlock(fmt.Sprintf("\n\n%s 一次最多读 %d token，比 agy 以为的小，所以它没有及时压缩。已经改过来：再发一条消息，它会先压缩，然后接着做。", model, limit)),
	})
}

// endOutdated ends an agy that runs with a window that is too large, so that reviveAgy starts one with the right one.
func (r *Relay) endOutdated() {
	if !r.outdated.Swap(false) {
		return
	}
	pid := r.processID()
	r.closeAgyInput() // agy ends when its client does
	for deadline := time.Now().Add(agyQuitWait); !r.isDown(); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			log.Printf("[acp-antigravity] agy did not end by itself within %s", agyQuitWait)
			if err := proc.KillProcessTree(pid); err != nil {
				log.Printf("[acp-antigravity] end agy: %v", err)
				return
			}
			deadline = time.Now().Add(agyQuitWait)
		}
	}
}

// lowerModelWindow sets the model's window in agy's config.json. false: it already is that small.
func lowerModelWindow(path, model string, limit int) (bool, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return false, err
	}
	var cfg map[string]any
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return false, err
	}
	models, _ := cfg["models"].(map[string]any)
	list, _ := models["list"].([]any)
	if source, _ := models["listSource"].(string); len(list) == 0 && source != "" {
		gateway, _ := cfg["gateway"].(map[string]any)
		if list, err = fetchModelList(source, gateway); err != nil {
			return false, err
		}
	}
	for _, entry := range list {
		m, _ := entry.(map[string]any)
		if id, _ := m["modelId"].(string); id != model {
			continue
		}
		if window, _ := m["maxTokens"].(float64); window > 0 && int(window) <= limit {
			return false, nil
		}
		m["maxTokens"] = limit
		if out, _ := m["maxOutputTokens"].(float64); int(out) > limit/4 {
			m["maxOutputTokens"] = limit / 4
		}
		models["list"] = list // agy reads this one before a listSource
		if raw, err = json.MarshalIndent(cfg, "", "  "); err != nil {
			return false, err
		}
		return true, fsutil.AtomicWriteFile(path, raw, false)
	}
	return false, errors.New("the model is not in the list")
}

// fetchModelList reads the list agy got from the gateway of this launch.
func fetchModelList(source string, gateway map[string]any) ([]any, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, source, nil)
	if err != nil {
		return nil, err
	}
	if key, _ := gateway["apiKey"].(string); key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	// Vantaloom's own gateway on this machine: no proxy, whatever the environment says.
	res, err := (&http.Client{Transport: &http.Transport{Proxy: nil}}).Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("the gateway's model list: HTTP %d", res.StatusCode)
	}
	var body struct {
		List []any `json:"list"`
	}
	if err := json.NewDecoder(io.LimitReader(res.Body, 4<<20)).Decode(&body); err != nil {
		return nil, err
	}
	return body.List, nil
}
