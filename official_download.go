package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"path"
	"strings"

	acphostv1 "vantaloom.dev/proto/gen/vantaloom/plugins/acp_host/v1"
	"vantaloom.dev/sdk/go/acp/adapterkit"
)

func agyURLBaseFilename(dlURL string) string {
	raw := strings.TrimSpace(dlURL)
	if u, err := url.Parse(raw); err == nil && strings.TrimSpace(u.Path) != "" {
		base := path.Base(u.Path)
		if base != "" && base != "." && base != "/" {
			return base
		}
	}
	if q := strings.IndexAny(raw, "?#"); q >= 0 {
		raw = raw[:q]
	}
	base := path.Base(raw)
	if base == "" || base == "." || base == "/" {
		return "agy-download"
	}
	return base
}

func detectAgyArchiveAndBinary(goos, dlURL string) (archiveFmt, binSubpath string) {
	baseLower := strings.ToLower(agyURLBaseFilename(dlURL))
	switch {
	case strings.HasSuffix(baseLower, ".tar.gz") || strings.HasSuffix(baseLower, ".tgz"):
		archiveFmt = "tar.gz"
	case strings.HasSuffix(baseLower, ".zip"):
		archiveFmt = "zip"
	default:
		archiveFmt = "raw"
	}
	if goos == "windows" {
		return archiveFmt, "agy.exe"
	}
	// Google's macOS (`cli_mac_*.tar.gz`) and Linux (`cli_linux_*.tar.gz`) tarballs pack a single `antigravity` binary.
	if archiveFmt == "tar.gz" && strings.HasPrefix(baseLower, "cli_") {
		return archiveFmt, "antigravity"
	}
	return archiveFmt, "agy"
}

// agyInstallSources (L42): Google's signed manifest is the only source and only names the newest release.
var agyInstallSources = []adapterkit.InstallSource{{ID: adapterkit.SourceOfficial}}

// agyManifestBase is Google's auto-updater manifest host (a variable so tests point it at a fake server).
var agyManifestBase = "https://antigravity-cli-auto-updater-974169037036.us-central1.run.app/manifests"

// resolveAgyDownload fetches Google's signed auto-updater manifest for the target platform through the agent's proxy.
// The platform list is not hard-coded: a 404 manifest means Google publishes no CLI for it (Windows arm64 appeared
// in 1.5.x).
func resolveAgyDownload(ctx context.Context, q adapterkit.ResolvedQuery, httpClient *http.Client) (*acphostv1.AcpAdapterServiceResolveDownloadResponse, error) {
	goos, goarch := q.Goos, q.Goarch
	noPackage := &acphostv1.AcpAdapterServiceResolveDownloadResponse{
		Notes: fmt.Sprintf("该平台 (%s/%s) 暂无 Antigravity CLI 官方签名发布包，请手动指定可执行文件路径。", goos, goarch),
	}
	if !isKnownAgyPlatform(goos, goarch) {
		return noPackage, nil
	}
	body, err := adapterkit.GetMetadata(ctx, httpClient, fmt.Sprintf("%s/%s_%s.json", agyManifestBase, goos, goarch), "application/json")
	if errors.Is(err, adapterkit.ErrNotFound) {
		return noPackage, nil
	}
	if err != nil {
		return nil, fmt.Errorf("获取 Antigravity 官方签名清单失败（请检查网络或配置代理）: %w", err)
	}
	var manifest struct {
		Version string `json:"version"`
		URL     string `json:"url"`
		SHA256  string `json:"sha256"`
		SHA512  string `json:"sha512"`
	}
	if err := json.Unmarshal(body, &manifest); err != nil {
		return nil, fmt.Errorf("解析 Antigravity 官方签名清单失败: %w", err)
	}
	dlURL := strings.TrimSpace(manifest.URL)
	if dlURL == "" {
		return nil, errors.New("Antigravity 官方签名清单缺少下载链接")
	}
	digest, err := agyManifestDigest(manifest.SHA512, manifest.SHA256)
	if err != nil {
		return nil, err
	}
	archiveFmt, bin := detectAgyArchiveAndBinary(goos, dlURL)
	return &acphostv1.AcpAdapterServiceResolveDownloadResponse{
		DownloadUrl:       dlURL,
		SuggestedFilename: agyURLBaseFilename(dlURL),
		ExpectedSha256:    digest,
		Version:           strings.TrimSpace(manifest.Version),
		ArchiveFormat:     archiveFmt,
		BinarySubpath:     bin,
		Notes:             "Google Antigravity CLI 官方发布包（含签名清单完整性校验）",
	}, nil
}

func isKnownAgyPlatform(goos, goarch string) bool {
	return (goos == "windows" || goos == "darwin" || goos == "linux") && (goarch == "amd64" || goarch == "arm64")
}

// agyManifestDigest is the manifest's checksum in the downloads plugin's form (`sha512:<hex>` preferred, else
// `sha256:<hex>`); a malformed or missing one is refused.
func agyManifestDigest(sha512, sha256 string) (string, error) {
	isHex := func(s string) bool { return strings.Trim(s, "0123456789abcdef") == "" }
	if s := strings.ToLower(strings.TrimSpace(sha512)); s != "" {
		if len(s) != 128 || !isHex(s) {
			return "", fmt.Errorf("Antigravity 官方签名清单的 sha512 格式不对（%d 字符）", len(s))
		}
		return "sha512:" + s, nil
	}
	if s := strings.ToLower(strings.TrimSpace(sha256)); s != "" {
		if len(s) != 64 || !isHex(s) {
			return "", fmt.Errorf("Antigravity 官方签名清单的 sha256 格式不对（%d 字符）", len(s))
		}
		return "sha256:" + s, nil
	}
	return "", errors.New("Antigravity 官方签名清单缺少完整性校验值")
}
