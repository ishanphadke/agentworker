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

// transcribe appends to the thread's transcript whatever the conversation
// holds that the file does not yet, and moves p.Transcribed past it.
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
func (r *Runner) transcribe(ctx context.Context, n *engine.Node, p *Park) error {
	if r.Transcripts == "" || p.Transcribed == len(p.Conversation) {
		return nil
	}
	if p.Transcribed > len(p.Conversation) {
		return fmt.Errorf("agents: node %q: the park says %d messages are transcribed and its conversation holds %d, so the transcript cannot be continued from it", n.ID, p.Transcribed, len(p.Conversation))
	}
	threadID, _ := engine.ThreadID(ctx)
	path, err := transcriptPath(r.Transcripts, threadID)
	if err != nil {
		return fmt.Errorf("agents: node %q: %w", n.ID, err)
	}
	if err := appendTranscript(path, p.Conversation[p.Transcribed:]); err != nil {
		return fmt.Errorf("agents: node %q: %w", n.ID, err)
	}
	p.Transcribed = len(p.Conversation)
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

// appendTranscript puts msgs at the end of the file at path, one JSON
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
func appendTranscript(path string, msgs []models.Message) error {
	var buf bytes.Buffer
	for _, m := range msgs {
		line, err := json.Marshal(m)
		if err != nil {
			return fmt.Errorf("encoding a %s message for the transcript: %w", m.Role, err)
		}
		buf.Write(line)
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
