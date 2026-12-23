package main

import (
	"testing"

	acphostv1 "vantaloom.dev/proto/gen/vantaloom/plugins/acp_host/v1"
)

// The gateway's list tells agy at least 128000: a smaller model gets its own point to compact at.
func TestCompactAtFor(t *testing.T) {
	models := []*acphostv1.SubagentModelInfo{{Id: "a::small", ContextWindow: 64000}, {Id: "a::large", ContextWindow: 200000}, {Id: "a::unknown"}}
	for id, want := range map[string]int{"a::small": 48000, "a::large": 0, "a::unknown": 0, "a::other": 0} {
		if got := compactAtFor(&acphostv1.PrepareLaunchRequest{ModelId: id, ConversationModels: models}); got != want {
			t.Errorf("%s compacts at %d, want %d", id, got, want)
		}
	}
}

// Those windows are also what the user sees, whichever id agy has for the model.
func TestSmallWindows(t *testing.T) {
	got := smallWindows(&acphostv1.PrepareLaunchRequest{ConversationModels: []*acphostv1.SubagentModelInfo{
		{Id: "a::small", ContextWindow: 64000}, {Id: "a::large", ContextWindow: 200000}, {Id: "a::unknown"},
	}})
	if len(got) != 2 || got["a::small"] != 64000 || got["small"] != 64000 {
		t.Fatalf("got %v", got)
	}
}
