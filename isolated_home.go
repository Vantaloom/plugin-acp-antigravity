package main

import (
	"path/filepath"

	"vantaloom.dev/plugins/acp-antigravity/relay"
)

// agyIsolatedHome is where a direct / gateway launch keeps agy's files: one folder per launch under the user's home,
// deleted when the session ends (EphemeralCleanupPaths). HOME / USERPROFILE stay the user's (git, ssh, npm and go in
// agy's commands need them); agy is pointed at the folder with its own flags, which it resolves as relay.DataDirs says:
//
//	~/.vantaloom-agy/<token>/                               root
//	~/.vantaloom-agy/<token>/.gemini/                       --gemini-dir ".vantaloom-agy/<token>/.gemini" (home-relative)
//	~/.vantaloom-agy/<token>/.gemini/config/config.json     gateway and models
//	~/.vantaloom-agy/<token>/.gemini/antigravity-cli/       --app-data-dir "antigravity-cli" (gemini-relative): brain/,
//	                                                        conversations/, conversation_summaries.db, log/
//
// Before 12-17 the app data folder was passed as ".vantaloom-agy/<token>/app", which agy put under the gemini folder
// (~/.vantaloom-agy/<token>/.gemini/.vantaloom-agy/<token>/app).
type agyIsolatedHome struct {
	root       string // deleted with the session
	geminiDir  string // absolute
	appDataDir string // absolute: where agy writes the conversation's files
	geminiArg  string // --gemini-dir value (relative to the home folder, forward slashes)
	appDataArg string // --app-data-dir value (relative to the gemini folder)
}

func isolatedAgyHome(home, token string) agyIsolatedHome {
	root := filepath.Join(home, ".vantaloom-agy", token)
	gemini := filepath.Join(root, ".gemini")
	return agyIsolatedHome{
		root:       root,
		geminiDir:  gemini,
		appDataDir: filepath.Join(gemini, relay.AppDataDirName),
		geminiArg:  ".vantaloom-agy/" + token + "/.gemini",
		appDataArg: relay.AppDataDirName,
	}
}

// args are the flags that point agy at the folder.
func (h agyIsolatedHome) args() []string {
	return []string{"--gemini-dir", h.geminiArg, "--app-data-dir", h.appDataArg}
}
