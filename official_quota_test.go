package main

import (
	"testing"
)

func TestParseAntigravityUsageJSON_UltraWithout5hAndRemainingFraction(t *testing.T) {
	// Google AI Ultra plan with per-model-group 7d windows and NO 5h window
	ultraJSON := []byte(`{
		"subscription_tier": "Google AI Ultra",
		"groups": [
			{
				"id": "gemini_pro",
				"display_name": "Gemini 2.5 Pro",
				"buckets": [
					{
						"window": "7d",
						"remaining_fraction": 0.85,
						"reset_time": "2026-12-14T08:00:00Z"
					}
				]
			},
			{
				"id": "claude_sonnet",
				"display_name": "Claude Sonnet",
				"buckets": [
					{
						"window": "7d",
						"remaining_fraction": 0.40,
						"reset_time": "2026-12-14T08:00:00Z"
					}
				]
			}
		]
	}`)

	res, err := ParseAntigravityUsageJSON("antigravity", ultraJSON)
	if err != nil {
		t.Fatalf("ParseAntigravityUsageJSON: %v", err)
	}
	if res.GetSubscriptionType() != "Google AI Ultra" {
		t.Fatalf("unexpected subscription type %q", res.GetSubscriptionType())
	}
	if len(res.GetWindows()) != 2 {
		t.Fatalf("expected 2 Ultra weekly buckets and 0 fake 5h buckets, got %+v", res.GetWindows())
	}
	if res.GetWindows()[0].GetUsedPercent() != 15.0 || res.GetWindows()[0].GetWindowDurationMins() != 10080 {
		t.Fatalf("expected 15%% used (from 0.85 remaining), got %+v", res.GetWindows()[0])
	}
	if res.GetWindows()[1].GetUsedPercent() != 60.0 {
		t.Fatalf("expected 60%% used (from 0.40 remaining), got %+v", res.GetWindows()[1])
	}
	for _, w := range res.GetWindows() {
		if w.GetWindowDurationMins() == 300 {
			t.Fatalf("Ultra without 5h bucket must not synthesize a 5h window: %+v", w)
		}
	}
}

func TestParseAntigravityUsageJSON_RealCLIEnvelopeAndEpochSentinel(t *testing.T) {
	realCLIJSON := []byte(`{
		"conversation_id": "",
		"status": "SUCCESS",
		"command": {
			"name": "usage",
			"data": {
				"groups": [
					{
						"name": "Gemini Models",
						"buckets": [
							{
								"id": "gemini-weekly",
								"name": "Weekly Limit Remaining",
								"window": "weekly",
								"remaining_fraction": 0.31258124113082886,
								"reset_time": "2026-12-13T02:08:07Z"
							},
							{
								"id": "gemini-5h",
								"name": "Five Hour Limit Remaining",
								"window": "5h",
								"remaining_fraction": 0.8129604458808899,
								"reset_time": "2026-12-09T09:33:29Z"
							}
						]
					},
					{
						"name": "Claude and GPT models",
						"buckets": [
							{
								"id": "3p-weekly",
								"name": "Weekly Limit Remaining",
								"window": "weekly",
								"remaining_fraction": 1,
								"reset_time": "1970-01-01T00:00:00Z"
							},
							{
								"id": "3p-5h",
								"name": "Five Hour Limit Remaining",
								"window": "5h",
								"remaining_fraction": 1,
								"reset_time": "1970-01-01T00:00:00Z"
							}
						]
					}
				]
			}
		}
	}`)

	res, err := ParseAntigravityUsageJSON("antigravity", realCLIJSON)
	if err != nil {
		t.Fatalf("ParseAntigravityUsageJSON real CLI envelope: %v", err)
	}
	if len(res.GetWindows()) != 4 {
		t.Fatalf("expected 4 windows from command.data.groups, got %d: %+v", len(res.GetWindows()), res.GetWindows())
	}
	w0 := res.GetWindows()[0]
	if w0.GetLabel() != "Gemini Models · 7 天额度" || w0.GetUsedPercent() != 68.7 || w0.GetResetsAtUnixMs() <= 0 {
		t.Fatalf("unexpected Gemini weekly bucket: %+v", w0)
	}
	w1 := res.GetWindows()[1]
	if w1.GetLabel() != "Gemini Models · 5 小时额度" || w1.GetUsedPercent() != 18.7 || w1.GetWindowDurationMins() != 300 {
		t.Fatalf("unexpected Gemini 5h bucket: %+v", w1)
	}
	w2 := res.GetWindows()[2]
	if w2.GetLabel() != "Claude and GPT models · 7 天额度" || w2.GetUsedPercent() != 0 || w2.GetResetsAtUnixMs() != 0 {
		t.Fatalf("expected untouched 1970-01-01 sentinel bucket to have resetsAtUnixMs=0, got %+v", w2)
	}
}
