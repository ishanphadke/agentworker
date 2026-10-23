package agents

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/models"
)

// A thread's transcript is one JSON object per line, appended and never
// rewritten, and every line names the node that wrote it, since every node
// and every retry of one in a thread share the file. There are two kinds
// of line:
//
//   - A message line is one models.Message of the conversation, decodable
//     as one, with what the loop knew about it beside the message's own
//     fields: node_start on the prompt that opens a run of the node, and
//     usage and finish_reason on each assistant turn.
//   - An event line records something the conversation does not hold. It
//     has an "event" field and no "role": a tool call that failed, with
//     its error and whether the model was shown it, or a model turn that
//     failed, with its error and what the server said about why it ended.
//
// Read in order, the message lines are the conversation and nothing else,
// so a reader that wants only the conversation skips the lines carrying an
// event.
//
// Beside node, both kinds carry the attempt and entry the engine placed
// the node attempt at (engine.Attempt and engine.Entry). They are the
// numbers a span records, so a transcript line can be matched to the
// spans of the calls it describes, and together with node they name one
// failed attempt, within the limits engine.Attempt's doc states. A line
// written outside a node attempt carries neither. lineHead is the one
// place a line's header is built.

// messageLine is a message line. See the comment above.
type messageLine struct {
	models.Message
	Node         string        `json:"node"`
	Attempt      *int          `json:"attempt,omitempty"`
	Entry        *int          `json:"entry,omitempty"`
	NodeStart    bool          `json:"node_start,omitempty"`
	Usage        *models.Usage `json:"usage,omitempty"`
	FinishReason string        `json:"finish_reason,omitempty"`
}

// eventLine is an event line. See the comment above.
type eventLine struct {
	Node         string        `json:"node"`
	Attempt      *int          `json:"attempt,omitempty"`
	Entry        *int          `json:"entry,omitempty"`
	Event        string        `json:"event"`
	Tool         string        `json:"tool,omitempty"`
	ToolCallID   string        `json:"tool_call_id,omitempty"`
	FedBack      bool          `json:"fed_back,omitempty"`
	Reprompted   bool          `json:"reprompted,omitempty"`
	Error        string        `json:"error"`
	FinishReason string        `json:"finish_reason,omitempty"`
	Usage        *models.Usage `json:"usage,omitempty"`
}

// The events an event line records.
const (
	// eventToolFailed is a tool call that failed. fed_back says the
	// failure was added to the conversation as that call's result, and
	// nothing more: the cap on consecutive failed turns is checked once
	// the turn is settled, so a turn whose failures were all fed back can
	// still end the node. When it does, a turn_failed line naming the cap
	// follows, and that line is what says the model was not called again.
	// fed_back false means the node failed on the call itself.
	eventToolFailed = "tool_failed"

	// eventTurnFailed is a model turn that produced nothing the loop
	// could use, or the turn whose refusals took the node past its cap on
	// consecutive failed turns. reprompted says whether the model was
	// asked again, or the node failed on it.
	eventTurnFailed = "turn_failed"
)

// lineHead is the header a line carries: the node that wrote it, and the
// attempt and entry the engine placed that node attempt at, when the line
// was written inside one. See the comment above.
func lineHead(ctx context.Context, n *engine.Node) (node string, attempt, entry *int) {
	if a, ok := engine.Attempt(ctx); ok {
		attempt = &a
	}
	if e, ok := engine.Entry(ctx); ok {
		entry = &e
	}
	return n.ID, attempt, entry
}

// transcribe appends to the thread's transcript whatever the conversation
// holds that the file does not yet, and moves p.Transcribed past it. note,
// when not nil, annotates the last of those messages: the loop calls this
// as each message is added, so the last one is the one it knows about.
//
// The loop calls it as it goes rather than when the run ends. A crashed,
// killed or hung process reaches neither terminal state, and those are
// exactly the runs whose transcript is worth having, so writing at the
// end would lose it precisely when it matters (agentworker-aqp). Written
// incrementally, success and failure fall out for free, and so does the
// crash: the file is current to the last message the loop put down.
//
// A transcript that cannot be written fails the node, for the reason a
// span that cannot be recorded does (see settle): carrying on from a
// message the file does not hold would leave a transcript claiming less
// happened than did.
func (r *Runner) transcribe(ctx context.Context, n *engine.Node, p *Park, note func(*messageLine)) error {
	if r.Transcripts == "" || p.Transcribed == len(p.Conversation) {
		return nil
	}
	if p.Transcribed > len(p.Conversation) {
		return fmt.Errorf("agents: node %q: the park says %d messages are transcribed and its conversation holds %d, so the transcript cannot be continued from it", n.ID, p.Transcribed, len(p.Conversation))
	}
	fresh := p.Conversation[p.Transcribed:]
	lines := make([]any, len(fresh))
	for i, m := range fresh {
		line := messageLine{Message: m}
		line.Node, line.Attempt, line.Entry = lineHead(ctx, n)
		if note != nil && i == len(fresh)-1 {
			note(&line)
		}
		lines[i] = line
	}
	if err := r.appendLines(ctx, n, lines); err != nil {
		return err
	}
	p.Transcribed = len(p.Conversation)
	return nil
}

// event appends one event line, after first writing out any message the
// file does not yet hold, so the event lands where it happened.
func (r *Runner) event(ctx context.Context, n *engine.Node, p *Park, line eventLine) error {
	if r.Transcripts == "" {
		return nil
	}
	if err := r.transcribe(ctx, n, p, nil); err != nil {
		return err
	}
	line.Node, line.Attempt, line.Entry = lineHead(ctx, n)
	return r.appendLines(ctx, n, []any{line})
}

// appendLines appends lines to the thread's transcript.
func (r *Runner) appendLines(ctx context.Context, n *engine.Node, lines []any) error {
	threadID, _ := engine.ThreadID(ctx)
	path, err := transcriptPath(r.Transcripts, threadID)
	if err != nil {
		return fmt.Errorf("agents: node %q: %w", n.ID, err)
	}
	if err := appendTranscript(path, lines); err != nil {
		return fmt.Errorf("agents: node %q: %w", n.ID, err)
	}
	return nil
}

// transcriptPath is where a thread's transcript lives under dir. The
// thread id is the file's name, so an id that is not one plain path
// element is refused rather than resolved: a thread id is free text off
// the command line, and this is the one place it becomes a path.
func transcriptPath(dir, threadID string) (string, error) {
	if threadID == "" {
		return "", errors.New("the context carries no thread id, so there is no transcript to append to")
	}
	if threadID == "." || threadID == ".." || filepath.Base(threadID) != threadID {
		return "", fmt.Errorf("thread id %q is not a plain file name, and a transcript is named by its thread", threadID)
	}
	return filepath.Join(dir, threadID+".jsonl"), nil
}

// appendTranscript puts lines at the end of the file at path, one JSON
// object per line, creating the file and its directory the first time.
//
// The lines go down in one write call, so a process that dies between two
// appends leaves a file ending at a line boundary, and what is there reads
// as JSONL however the loop stopped. Nothing is fsynced: the guarantee is
// against the process dying, which the page cache survives, not against
// the machine losing power.
//
// 0o700 and 0o600 for the reason the home directory is: a transcript is
// the model's words and the tools' results, the user's data and nobody
// else's business.
func appendTranscript(path string, lines []any) error {
	var buf bytes.Buffer
	for _, l := range lines {
		encoded, err := json.Marshal(l)
		if err != nil {
			return fmt.Errorf("encoding a transcript line: %w", err)
		}
		buf.Write(encoded)
		buf.WriteByte('\n')
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return fmt.Errorf("creating the transcript directory: %w", err)
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o600)
	if err != nil {
		return fmt.Errorf("opening the transcript: %w", err)
	}
	if _, err := f.Write(buf.Bytes()); err != nil {
		f.Close()
		return fmt.Errorf("appending to the transcript %s: %w", path, err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("closing the transcript %s: %w", path, err)
	}
	return nil
}
