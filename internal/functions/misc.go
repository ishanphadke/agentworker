package functions

import "github.com/ishanphadke/agentworker/internal/engine"

// recordEmptyWindow marks a run that found nothing to do, the way
// email-digest's fetch node lands here when a search window turns up no
// mail. It takes no arguments and has nowhere further to route: it is a
// dead end that leaves a trace of why the run ended without one.
func recordEmptyWindow(args map[string]any) (engine.Writes, string, error) {
	return engine.Writes{"digest": "No messages arrived in this window."}, "", nil
}
