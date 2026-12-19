package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"strings"
	"time"

	acphostv1 "vantaloom.dev/proto/gen/vantaloom/plugins/acp_host/v1"
	"vantaloom.dev/sdk/go/acp/adapterkit"
	"vantaloom.dev/sdk/go/proc"
)

// The official subscription's quota (B1: vendor detail lives in the adapter, the host only asks it). agy has no ACP
// method for it; `agy usage --json` prints it. The host hands over the official-track launch plan (executable — our
// relay in front of agy —, its arguments and environment, so the user's launch alias and proxy apply).

func queryAgyOfficialQuota(ctx context.Context, rtID string, plan *acphostv1.AcpLaunchPlan) (*acphostv1.AcpAdapterServiceQueryOfficialQuotaResponse, error) {
	exe := strings.TrimSpace(plan.GetExecutablePath())
	if args := plan.GetArgs(); len(args) >= 2 && args[0] == flagRelayAgyStdio {
		exe = strings.TrimSpace(args[1]) // the relay's own agy
	}
	if exe == "" {
		return nil, errors.New("未找到 Antigravity 可执行程序")
	}
	var stdoutBuf, stderrBuf bytes.Buffer
	bin, args := exe, []string{"usage", "--json"}
	if low := strings.ToLower(exe); strings.HasSuffix(low, ".cmd") || strings.HasSuffix(low, ".bat") {
		bin, args = "cmd.exe", []string{"/d", "/s", "/c", exe, "usage", "--json"}
	}
	mp, err := proc.Start(ctx, proc.Spec{
		Path:   bin,
		Args:   args,
		Env:    append(os.Environ(), plan.GetEnv()...),
		Stdout: &stdoutBuf,
		Stderr: &stderrBuf,
	})
	if err != nil {
		return nil, fmt.Errorf("启动 Antigravity 额度查询失败: %w", err)
	}
	waitErr := mp.Wait()
	if waitErr != nil && stdoutBuf.Len() == 0 {
		if errTxt := strings.TrimSpace(stderrBuf.String()); errTxt != "" {
			return nil, errors.New(errTxt)
		}
		if ctx.Err() != nil {
			return nil, errors.New("Antigravity 额度查询超时，请检查该智能体的网络代理配置")
		}
		return nil, waitErr
	}
	res, err := ParseAntigravityUsageJSON(rtID, stdoutBuf.Bytes())
	if err != nil {
		if errTxt := strings.TrimSpace(stderrBuf.String()); errTxt != "" {
			return nil, errors.New(errTxt)
		}
		if outTxt := strings.TrimSpace(stdoutBuf.String()); outTxt != "" && !strings.HasPrefix(outTxt, "{") {
			return nil, errors.New(outTxt)
		}
		if ctx.Err() != nil {
			return nil, errors.New("Antigravity 额度查询超时，请检查该智能体的网络代理配置")
		}
		return nil, err
	}
	return &acphostv1.AcpAdapterServiceQueryOfficialQuotaResponse{SubscriptionType: res.GetSubscriptionType(), Windows: res.GetWindows()}, nil
}

type agyBucketRaw struct {
	ID                  string   `json:"id"`
	Name                string   `json:"name"`
	ModelID             string   `json:"model_id"`
	ModelIDCamel        string   `json:"modelId"`
	DisplayName         string   `json:"display_name"`
	DisplayNameCamel    string   `json:"displayName"`
	Window              string   `json:"window"`
	RemainingFraction   *float64 `json:"remaining_fraction"`
	RemainingFracCamel  *float64 `json:"remainingFraction"`
	RemainingPercentage *float64 `json:"remaining_percentage"`
	RemainingPctCamel   *float64 `json:"remainingPercentage"`
	UsedPercentage      *float64 `json:"used_percentage"`
	UsedPctCamel        *float64 `json:"usedPercentage"`
	ResetTime           string   `json:"reset_time"`
	ResetTimeCamel      string   `json:"resetTime"`
	ResetInSeconds      *int64   `json:"reset_in_seconds"`
	ResetInSecCamel     *int64   `json:"resetInSeconds"`
}

type agyGroupRaw struct {
	ID               string         `json:"id"`
	Name             string         `json:"name"`
	DisplayName      string         `json:"display_name"`
	DisplayNameCamel string         `json:"displayName"`
	Buckets          []agyBucketRaw `json:"buckets"`
}

func isGenericAgyWindowBucketName(s string) bool {
	low := strings.ToLower(strings.TrimSpace(s))
	switch low {
	case "", "weekly limit remaining", "five hour limit remaining", "5-hour limit remaining", "5 hour limit remaining", "daily limit remaining":
		return true
	default:
		return false
	}
}

// ParseAntigravityUsageJSON parses `agy usage --json` (both `command.data.groups` CLI envelope and
// top-level `groups`/`buckets` summary format) into normalized `RuntimeQuotaWindow` entries, converting
// remaining fraction (`0..1`) into used percentage (`0..100`), parsing RFC3339 UTC `reset_time` into exact
// Unix epoch milliseconds (suppressing `1970-01-01T00:00:00Z` sentinel timestamps on untouched 100% buckets),
// and cleanly handling Google AI Ultra or model-group plans without a 5-hour window.
func ParseAntigravityUsageJSON(rtID string, raw []byte) (*acphostv1.QueryRuntimeQuotaResponse, error) {
	trimmed := bytes.TrimSpace(raw)
	if idx := bytes.IndexByte(trimmed, '{'); idx >= 0 {
		trimmed = trimmed[idx:]
	} else {
		if len(trimmed) > 0 {
			return nil, errors.New(string(trimmed))
		}
		return nil, errors.New("agy usage --json 返回为空")
	}

	var doc struct {
		Status           string         `json:"status"`
		Error            string         `json:"error"`
		Tier             string         `json:"tier"`
		SubscriptionTier string         `json:"subscription_tier"`
		PlanName         string         `json:"plan_name"`
		PlanNameCamel    string         `json:"planName"`
		Buckets          []agyBucketRaw `json:"buckets"`
		Groups           []agyGroupRaw  `json:"groups"`
		Command          struct {
			Data struct {
				Tier             string         `json:"tier"`
				SubscriptionTier string         `json:"subscription_tier"`
				PlanName         string         `json:"plan_name"`
				PlanNameCamel    string         `json:"planName"`
				Buckets          []agyBucketRaw `json:"buckets"`
				Groups           []agyGroupRaw  `json:"groups"`
			} `json:"data"`
		} `json:"command"`
	}
	if err := json.Unmarshal(trimmed, &doc); err != nil {
		return nil, fmt.Errorf("解析 agy usage --json 失败: %w", err)
	}
	if strings.TrimSpace(doc.Error) != "" {
		return nil, errors.New(strings.TrimSpace(doc.Error))
	}

	subType := adapterkit.FirstNonEmpty(
		doc.PlanName, doc.PlanNameCamel, doc.SubscriptionTier, doc.Tier,
		doc.Command.Data.PlanName, doc.Command.Data.PlanNameCamel, doc.Command.Data.SubscriptionTier, doc.Command.Data.Tier,
	)
	nowMs := time.Now().UnixMilli()
	out := &acphostv1.QueryRuntimeQuotaResponse{
		RuntimeId:        rtID,
		SubscriptionType: strings.TrimSpace(subType),
		FetchedAtUnixMs:  nowMs,
	}

	seenKeys := make(map[string]struct{})
	addBucket := func(groupLabel string, b agyBucketRaw, idx int) {
		var usedPct float64
		hasValue := false
		switch {
		case b.UsedPercentage != nil:
			usedPct = *b.UsedPercentage
			hasValue = true
		case b.UsedPctCamel != nil:
			usedPct = *b.UsedPctCamel
			hasValue = true
		case b.RemainingFraction != nil:
			usedPct = (1.0 - *b.RemainingFraction) * 100.0
			hasValue = true
		case b.RemainingFracCamel != nil:
			usedPct = (1.0 - *b.RemainingFracCamel) * 100.0
			hasValue = true
		case b.RemainingPercentage != nil:
			usedPct = 100.0 - *b.RemainingPercentage
			hasValue = true
		case b.RemainingPctCamel != nil:
			usedPct = 100.0 - *b.RemainingPctCamel
			hasValue = true
		}
		if !hasValue {
			return
		}
		if math.IsNaN(usedPct) || math.IsInf(usedPct, 0) || usedPct < 0 {
			usedPct = 0
		} else if usedPct > 100 {
			usedPct = 100
		}
		usedPct = math.Round(usedPct*10) / 10

		winRaw := strings.ToLower(strings.TrimSpace(b.Window))
		var mins uint32
		var winLabel string
		switch winRaw {
		case "5h", "300m", "five_hour", "5_hour":
			mins = 300
			winLabel = "5 小时额度"
		case "7d", "168h", "10080m", "weekly", "seven_day", "7_day":
			mins = 10080
			winLabel = "7 天额度"
		case "24h", "1d", "daily":
			mins = 1440
			winLabel = "24 小时额度"
		default:
			if winRaw != "" {
				winLabel = b.Window + " 额度"
			}
		}

		bucketSpecific := strings.TrimSpace(adapterkit.FirstNonEmpty(b.DisplayName, b.DisplayNameCamel, b.Name))
		if isGenericAgyWindowBucketName(bucketSpecific) {
			bucketSpecific = ""
		}
		name := strings.TrimSpace(adapterkit.FirstNonEmpty(bucketSpecific, groupLabel, b.ModelID, b.ModelIDCamel))
		var label string
		switch {
		case name != "" && winLabel != "":
			label = name + " · " + winLabel
		case winLabel != "":
			label = winLabel
		case name != "":
			if strings.HasSuffix(name, "额度") {
				label = name
			} else {
				label = name + " 额度"
			}
		default:
			label = fmt.Sprintf("额度 #%d", idx+1)
		}

		var resetsMs int64
		resetStr := strings.TrimSpace(adapterkit.FirstNonEmpty(b.ResetTime, b.ResetTimeCamel))
		if resetStr != "" {
			for _, layout := range []string{time.RFC3339Nano, time.RFC3339} {
				if t, err := time.Parse(layout, resetStr); err == nil {
					if t.UTC().Year() > 1971 {
						resetsMs = t.UTC().UnixMilli()
					}
					break
				}
			}
		}
		if resetsMs == 0 {
			if b.ResetInSeconds != nil && *b.ResetInSeconds > 0 {
				resetsMs = nowMs + (*b.ResetInSeconds * 1000)
			} else if b.ResetInSecCamel != nil && *b.ResetInSecCamel > 0 {
				resetsMs = nowMs + (*b.ResetInSecCamel * 1000)
			}
		}

		dedupKey := strings.ToLower(strings.TrimSpace(adapterkit.FirstNonEmpty(b.ID, b.ModelID, b.ModelIDCamel, groupLabel, label))) + "|" + winRaw
		if _, dup := seenKeys[dedupKey]; dup {
			return
		}
		seenKeys[dedupKey] = struct{}{}

		out.Windows = append(out.Windows, &acphostv1.RuntimeQuotaWindow{
			Key:                fmt.Sprintf("agy:%s", dedupKey),
			Label:              label,
			UsedPercent:        usedPct,
			ResetsAtUnixMs:     resetsMs,
			WindowDurationMins: mins,
		})
	}

	allGroups := doc.Groups
	if len(doc.Command.Data.Groups) > 0 {
		allGroups = append(allGroups, doc.Command.Data.Groups...)
	}
	for _, g := range allGroups {
		gLbl := adapterkit.FirstNonEmpty(g.DisplayName, g.DisplayNameCamel, g.Name, g.ID)
		for i, b := range g.Buckets {
			addBucket(gLbl, b, i)
		}
	}
	for i, b := range doc.Buckets {
		addBucket("", b, i)
	}
	for i, b := range doc.Command.Data.Buckets {
		addBucket("", b, i)
	}
	return out, nil
}
