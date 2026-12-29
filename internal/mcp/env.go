package mcp

import "os"

// passedEnv names the variables of this process a mounted server is
// started with. Everything else stays here. The parent's environment
// holds model API keys, and a list of names to withhold would have to
// guess every name a secret might have, so this is a list of names to
// pass: a variable nobody thought about is not passed on.
//
// Each is here because an ordinary program needs it to start, to find its
// files, or to read text and time as the person running it does. A proxy
// variable is left out because its URL can carry a password.
var passedEnv = []string{
	"PATH",            // finding the programs it runs, such as the node behind npx
	"HOME",            // its configuration and caches
	"USER", "LOGNAME", // who it runs as
	"TMPDIR",                     // on macOS, the only temporary directory private to the user
	"LANG", "LC_ALL", "LC_CTYPE", // text encoding
	"TZ", // local time

	// Windows' names for the same things, and what it needs to start a
	// process and load its libraries. They are not set elsewhere.
	"SYSTEMROOT", "SYSTEMDRIVE", "WINDIR", "COMSPEC", "PATHEXT",
	"USERPROFILE", "HOMEDRIVE", "HOMEPATH", "USERNAME",
	"APPDATA", "LOCALAPPDATA", "PROGRAMDATA", "PROGRAMFILES",
	"TEMP", "TMP",
}

// environment returns the variables among names that this process has set,
// as exec.Cmd.Env wants them. The result is never nil, even when nothing
// matches: exec reads a nil Env as "inherit everything", which would turn
// an empty list into the widest one.
func environment(names []string) []string {
	env := make([]string, 0, len(names))
	for _, name := range names {
		if value, ok := os.LookupEnv(name); ok {
			env = append(env, name+"="+value)
		}
	}
	return env
}
