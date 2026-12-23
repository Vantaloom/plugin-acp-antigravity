package relay

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func TestNamedLimit(t *testing.T) {
	for text, want := range map[string]int{
		"⚠ This model's maximum context length is 65536 tokens. However, you requested 70000 tokens (60000 in the messages, 10000 in the completion).": 65536,
		"\n⚠ prompt is too long: 210000 tokens > 200000 maximum":                                                                                       200000,
		"⚠ The input token count (1200000) exceeds the maximum number of tokens allowed (1048576).":                                                    1048576,
		"⚠ unavailable": 0,
		"The error was: This model's maximum context length is 65536 tokens.": 0,
	} {
		if got := namedLimit(text); got != want {
			t.Errorf("%q names %d, want %d", text, got, want)
		}
	}
}

func TestLowerModelWindow(t *testing.T) {
	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer key" || r.URL.Query().Get("format") != "antigravity" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		_, _ = w.Write([]byte(`{"list":[{"modelId":"small","maxTokens":128000,"maxOutputTokens":16384},{"modelId":"big","maxTokens":200000,"maxOutputTokens":16384}]}`))
	}))
	defer gateway.Close()
	path := filepath.Join(t.TempDir(), "config.json")
	write := func(models map[string]any) {
		raw, _ := json.Marshal(map[string]any{"gateway": map[string]any{"apiKey": "key"}, "models": models})
		if err := os.WriteFile(path, raw, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	windows := func() map[string]float64 {
		var cfg struct {
			Models struct {
				List []struct {
					ModelID         string  `json:"modelId"`
					MaxTokens       float64 `json:"maxTokens"`
					MaxOutputTokens float64 `json:"maxOutputTokens"`
				} `json:"list"`
			} `json:"models"`
		}
		raw, _ := os.ReadFile(path)
		_ = json.Unmarshal(raw, &cfg)
		out := map[string]float64{}
		for _, m := range cfg.Models.List {
			out[m.ModelID], out[m.ModelID+" out"] = m.MaxTokens, m.MaxOutputTokens
		}
		return out
	}
	write(map[string]any{"defaultModelId": "small", "listSource": gateway.URL + "/v1/models?format=antigravity"})
	if lowered, err := lowerModelWindow(path, "small", 60000); !lowered || err != nil {
		t.Fatalf("%v %v", lowered, err)
	}
	if got := windows(); got["small"] != 60000 || got["small out"] != 15000 || got["big"] != 200000 {
		t.Fatalf("the list says %v", got)
	}
	if lowered, err := lowerModelWindow(path, "small", 60000); lowered || err != nil {
		t.Fatalf("a window agy knows is no news: %v %v", lowered, err)
	}
	if _, err := lowerModelWindow(path, "unknown", 60000); err == nil {
		t.Fatal("a model that is not in the list was changed")
	}
}

// The window shown is the model's own when agy was told a larger one.
func TestTheRealWindowIsShown(t *testing.T) {
	h := newReflHarness(t)
	h.relay.smallWindows = map[string]uint64{"small": 60000}
	h.setup(true, []string{"default"})
	shown := func(size int) any {
		h.fromAgyUpdate(map[string]any{"sessionUpdate": "usage_update", "used": 9000, "size": size})
		return h.hostReads()["params"].(map[string]any)["update"].(map[string]any)["size"]
	}
	if got := shown(128000); got != float64(128000) {
		t.Fatalf("a model whose window agy knows: %v", got)
	}
	h.relay.conv.get(mainConv).noteSetting("session/set_config_option", json.RawMessage(`{"configId":"model","value":"small"}`))
	if got := shown(128000); got != float64(60000) {
		t.Fatalf("the smaller model: %v", got)
	}
	if got := shown(40000); got != float64(40000) {
		t.Fatalf("agy found out that it is even smaller: %v", got)
	}
}
