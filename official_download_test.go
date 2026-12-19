package main

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"

	"vantaloom.dev/sdk/go/acp/adapterkit"
)

func agyQuery(goos, goarch string) adapterkit.ResolvedQuery {
	return adapterkit.ResolvedQuery{DownloadQuery: adapterkit.DownloadQuery{Goos: goos, Goarch: goarch, Source: adapterkit.SourceOfficial}}
}

type manifestTransport struct {
	url    string
	body   string
	status int
}

func (m *manifestTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	m.url = r.URL.String()
	body := m.body
	if body == "" {
		body = `{"version":"1.5.2","url":"https://dl.example/agy-1.5.2-windows-amd64.zip","sha256":"` + strings.Repeat("ab", 32) + `"}`
	}
	status := m.status
	if status == 0 {
		status = 200
	}
	return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body)), Header: http.Header{}, Request: r}, nil
}

// B1: the package comes from Google's signed manifest for the platform, fetched with the client the host gave (the
// agent's proxy); the answer names the executable inside.
func TestAgyDownloadReadsTheManifestThroughTheGivenClient(t *testing.T) {
	tr := &manifestTransport{}
	res, err := resolveAgyDownload(context.Background(), agyQuery("windows", "amd64"), &http.Client{Transport: tr})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasSuffix(tr.url, "/manifests/windows_amd64.json") {
		t.Fatalf("manifest url %q", tr.url)
	}
	if res.GetDownloadUrl() != "https://dl.example/agy-1.5.2-windows-amd64.zip" || res.GetSuggestedFilename() != "agy-1.5.2-windows-amd64.zip" ||
		res.GetExpectedSha256() != "sha256:"+strings.Repeat("ab", 32) || res.GetVersion() != "1.5.2" || res.GetArchiveFormat() != "zip" || res.GetBinarySubpath() != "agy.exe" {
		t.Fatalf("%+v", res)
	}
}

func TestAgyDownloadSupportsSHA512AndMacOSLinuxTarballs(t *testing.T) {
	sha512Hex := strings.Repeat("a1", 64)
	cases := []struct {
		goos, goarch string
		wantManifest string
		dlURL        string
		wantFmt      string
		wantBin      string
	}{
		{
			goos: "darwin", goarch: "arm64",
			wantManifest: "/manifests/darwin_arm64.json",
			dlURL:        "https://storage.googleapis.com/antigravity-public/antigravity-cli/1.5.29-1/darwin-arm/cli_mac_arm64.tar.gz",
			wantFmt:      "tar.gz",
			wantBin:      "antigravity",
		},
		{
			goos: "darwin", goarch: "amd64",
			wantManifest: "/manifests/darwin_amd64.json",
			dlURL:        "https://storage.googleapis.com/antigravity-public/antigravity-cli/1.5.29-1/darwin-x64/cli_mac_x64.tar.gz",
			wantFmt:      "tar.gz",
			wantBin:      "antigravity",
		},
		{
			goos: "linux", goarch: "amd64",
			wantManifest: "/manifests/linux_amd64.json",
			dlURL:        "https://storage.googleapis.com/antigravity-public/antigravity-cli/1.5.29-1/linux-x64/cli_linux_x64.tar.gz",
			wantFmt:      "tar.gz",
			wantBin:      "antigravity",
		},
		{
			goos: "linux", goarch: "arm64",
			wantManifest: "/manifests/linux_arm64.json",
			dlURL:        "https://storage.googleapis.com/antigravity-public/antigravity-cli/1.5.29-1/linux-arm/cli_linux_arm64.tar.gz",
			wantFmt:      "tar.gz",
			wantBin:      "antigravity",
		},
		{
			goos: "windows", goarch: "amd64",
			wantManifest: "/manifests/windows_amd64.json",
			dlURL:        "https://storage.googleapis.com/antigravity-public/antigravity-cli/1.5.29-1/windows-x64/cli_windows_x64.exe",
			wantFmt:      "raw",
			wantBin:      "agy.exe",
		},
	}
	for _, tc := range cases {
		tr := &manifestTransport{
			body: `{"version":"1.5.29","url":"` + tc.dlURL + `","sha512":"` + strings.ToUpper(sha512Hex) + `"}`,
		}
		res, err := resolveAgyDownload(context.Background(), agyQuery(tc.goos, tc.goarch), &http.Client{Transport: tr})
		if err != nil {
			t.Fatalf("%s/%s: %v", tc.goos, tc.goarch, err)
		}
		if !strings.HasSuffix(tr.url, tc.wantManifest) {
			t.Fatalf("%s/%s manifest url %q", tc.goos, tc.goarch, tr.url)
		}
		if res.GetArchiveFormat() != tc.wantFmt || res.GetBinarySubpath() != tc.wantBin || res.GetExpectedSha256() != "sha512:"+sha512Hex {
			t.Fatalf("%s/%s got fmt=%q bin=%q sha=%q", tc.goos, tc.goarch, res.GetArchiveFormat(), res.GetBinarySubpath(), res.GetExpectedSha256())
		}
	}

	// Unsupported platform returns clean unavailable note without making a network request
	trUnsupported := &manifestTransport{}
	unsupported, err := resolveAgyDownload(context.Background(), agyQuery("freebsd", "amd64"), &http.Client{Transport: trUnsupported})
	if err != nil || unsupported.GetDownloadUrl() != "" || trUnsupported.url != "" || unsupported.GetNotes() == "" {
		t.Fatalf("unexpected unsupported target result: %+v url=%q err=%v", unsupported, trUnsupported.url, err)
	}
}

// L42: no hard-coded platform list — a 404 manifest is "no package for this platform"; a malformed checksum is refused.
func TestAgyDownloadTreatsAMissingManifestAsNoPackageAndRefusesBadDigests(t *testing.T) {
	tr := &manifestTransport{status: 404, body: "not found"}
	res, err := resolveAgyDownload(context.Background(), agyQuery("windows", "arm64"), &http.Client{Transport: tr})
	if err != nil || res.GetDownloadUrl() != "" || res.GetNotes() == "" || !strings.HasSuffix(tr.url, "/manifests/windows_arm64.json") {
		t.Fatalf("404 manifest: %+v %v", res, err)
	}
	bad := &manifestTransport{body: `{"version":"1.5.32","url":"https://dl.example/cli_windows_arm64.exe","sha512":"abc"}`}
	if _, err := resolveAgyDownload(context.Background(), agyQuery("windows", "arm64"), &http.Client{Transport: bad}); err == nil {
		t.Fatal("a malformed sha512 was accepted")
	}
}
