package main

import (
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"connectrpc.com/connect"

	acphostv1 "vantaloom.dev/proto/gen/vantaloom/plugins/acp_host/v1"
	"vantaloom.dev/sdk/go/acp/adapterkit"
)

// Official subscription (G6): Antigravity loads skills from a workspace's .agents/skills, and `--add-dir` adds a
// directory to the workspace (measured with agy 1.5.x: a skill under <added>/.agents/skills is listed to the model like
// the user's own). The conversation's Vantaloom skills go into such a directory in the runtime data dir; ~/.gemini is
// not written, and the directory goes with the session.

// materializeAgySkillsDir writes the request's skill folders under <dir>/.agents/skills ("" = no skills).
func materializeAgySkillsDir(req *acphostv1.PrepareLaunchRequest, draft *adapterkit.LaunchDraft) (string, error) {
	folders := req.GetSkillFolders()
	if len(folders) == 0 {
		return "", nil
	}
	rtDir := strings.TrimSpace(req.GetRuntimeDataDir())
	if rtDir == "" {
		return "", connect.NewError(connect.CodeInvalidArgument, errors.New("runtime_data_dir is required to load Vantaloom's skills into antigravity"))
	}
	root := filepath.Join(rtDir, fmt.Sprintf("agy-skills-%d", time.Now().UnixNano()))
	if err := adapterkit.CopySkillFolders(folders, filepath.Join(root, ".agents", "skills")); err != nil {
		return "", err
	}
	draft.EphemeralCleanupPaths = append(draft.EphemeralCleanupPaths, root)
	return root, nil
}
