package main

// 「导入已有会话」(L45): the user's own Antigravity conversations (brain transcripts, read only) listed and read into
// canonical rounds.

import (
	"context"
	"errors"
	"strings"

	"vantaloom.dev/plugins/acp-antigravity/transcript"
	acphostv1 "vantaloom.dev/proto/gen/vantaloom/plugins/acp_host/v1"
	"vantaloom.dev/sdk/go/acp/adapterkit"
)

var sessionCatalog = adapterkit.NewSessionCatalog()

// storeRoots are the brain folders 「导入已有会话」 reads: the folder chosen in the import dialog (L54; an Antigravity
// folder counts as its `brain`), else the default CLI and IDE brain folders.
func storeRoots(ov *acphostv1.RuntimeOverrideConfig, brainRoots func() []string) ([]string, error) {
	dir, set, err := adapterkit.SessionStoreOverride(ov, "brain")
	if err != nil {
		return nil, err
	}
	if set {
		return []string{dir}, nil
	}
	return brainRoots(), nil
}

func listAgySessions(brainRoots func() []string) func(context.Context, *acphostv1.AcpAdapterServiceListExternalSessionsRequest) (*acphostv1.AcpAdapterServiceListExternalSessionsResponse, error) {
	return func(ctx context.Context, req *acphostv1.AcpAdapterServiceListExternalSessionsRequest) (*acphostv1.AcpAdapterServiceListExternalSessionsResponse, error) {
		roots, err := storeRoots(req.GetUserOverride(), brainRoots)
		if err != nil {
			return nil, err
		}
		files, err := transcript.SessionFiles(roots)
		if err != nil {
			return nil, err
		}
		entries, err := sessionCatalog.Peek(ctx, files, transcript.PeekTranscript)
		if err != nil {
			return nil, err
		}
		return adapterkit.PageSessions(entries, "antigravity", roots, req), nil
	}
}

func importAgySession(brainRoots func() []string) func(context.Context, *acphostv1.AcpAdapterServiceImportExternalSessionRequest) (*acphostv1.AcpAdapterServiceImportExternalSessionResponse, error) {
	return func(_ context.Context, req *acphostv1.AcpAdapterServiceImportExternalSessionRequest) (*acphostv1.AcpAdapterServiceImportExternalSessionResponse, error) {
		src := strings.TrimSpace(req.GetSourcePath())
		if src == "" {
			if strings.TrimSpace(req.GetSessionId()) == "" {
				return nil, errors.New("source_path or session_id is required")
			}
			roots, err := storeRoots(req.GetUserOverride(), brainRoots)
			if err != nil {
				return nil, err
			}
			if src, err = transcript.FindAntigravitySessionByID(roots, req.GetSessionId()); err != nil {
				return nil, err
			}
		}
		title, cwd, rounds, err := transcript.ImportAntigravityTranscript(src)
		if err != nil {
			return nil, err
		}
		return &acphostv1.AcpAdapterServiceImportExternalSessionResponse{Title: title, Cwd: cwd, Rounds: rounds}, nil
	}
}
