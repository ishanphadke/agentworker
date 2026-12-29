package tools

import (
	"context"
	"fmt"

	"github.com/ishanphadke/agentworker/internal/engine"
)

// Note is a call about to be made, as a Notebook saves it. Step is
// engine.Step: the checkpoint that will hold the call's result, so a
// thread whose newest checkpoint is older has nothing to show whether the
// call happened.
type Note struct {
	Thread, Node, Tool, Surface string
	Step                        int
}

// Notebook saves a note before each call that is not safe to repeat.
//
// A span cannot do this job. It is recorded after the handler returns,
// since it says what came of the call, so a process that dies during one
// leaves no trace of it, and a run continued from its last checkpoint
// would make the call again without knowing.
type Notebook interface {
	SaveNote(ctx context.Context, n Note) error
}

type notebookKey struct{}

// WithNotebook returns ctx carrying nb, and every call dispatched under it
// is noted there first. It travels on the context because it belongs to
// one run, where a ToolRunner's fields belong to the installation. A run
// nothing will ever continue after a crash carries none.
func WithNotebook(ctx context.Context, nb Notebook) context.Context {
	return context.WithValue(ctx, notebookKey{}, nb)
}

// noteCall saves the note for a call about to run. A note that cannot be saved
// refuses the call: it is what stops a crash from making it twice.
func noteCall(ctx context.Context, tool Tool, surface string) error {
	nb, ok := ctx.Value(notebookKey{}).(Notebook)
	if !ok || tool.Repeatable {
		return nil
	}
	thread, _ := engine.ThreadID(ctx)
	node, _, _, step := engine.Where(ctx)
	if err := nb.SaveNote(ctx, Note{Thread: thread, Node: node, Tool: tool.Name, Surface: surface, Step: step}); err != nil {
		return fmt.Errorf("tool %q: not running a call that could not be noted first: %w", tool.Name, err)
	}
	return nil
}
