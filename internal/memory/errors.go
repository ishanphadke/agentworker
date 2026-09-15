package memory

import (
	"errors"
	"fmt"
	"strings"
)

// ErrRecordNotFound reports a record id that does not exist on the branch
// a read targeted.
var ErrRecordNotFound = errors.New("memory: record not found")

// ErrUnknownGroup reports a group name nothing has created. It is a
// sentinel rather than prose because a caller that named the group, an
// agent especially, can name a different one, and update_memory reports
// it back as a bad argument rather than failing the run over it (see
// tools.go).
var ErrUnknownGroup = errors.New("unknown memory group")

// BadWriteError reports a write the store refused because of the values
// it was handed rather than because of anything about the store: content
// with nothing in it, a record told to supersede itself, the same
// supersede target named twice. It is its own type for the reason
// BlockLimitError is: every one of them is fixed by writing something
// else, so update_memory hands it back to its caller to fix instead of
// failing the run (see tools.go).
type BadWriteError struct{ Reason string }

func (e *BadWriteError) Error() string { return "memory: " + e.Reason }

// BlockLimitError reports a block write that exceeded its label's
// character limit. The write did not land in any form. A block is never
// silently truncated, so the caller compacts and retries.
type BlockLimitError struct {
	Label string
	Size  int
	Limit int
}

func (e *BlockLimitError) Error() string {
	return fmt.Sprintf("memory: block %q write of %d chars exceeds limit of %d", e.Label, e.Size, e.Limit)
}

// AlreadySupersededError reports a supersede target that is already dead,
// naming the record that superseded it. A record dies at most once: a
// second superseder is rejected rather than rewriting the edge.
type AlreadySupersededError struct {
	ID string
	By string
}

func (e *AlreadySupersededError) Error() string {
	return fmt.Sprintf("memory: record %s is already superseded by %s", e.ID, e.By)
}

// ErrNoPrimaryKey reports a conflicted table with no primary key to
// render a key from. It reaches a caller wrapped in an entry of
// MergeConflictError.KeyErrors. Matching on it is how a caller separates
// a table that has no key from a table whose key could not be read.
var ErrNoPrimaryKey = errors.New("memory: table has no primary key")

// ConflictKey names one row two branches edited incompatibly. Table is
// the table that conflicted and Key is that row's primary key rendered as
// text: the block label, the record id, and so on.
//
// A single-column key is exactly what its column holds, except that a
// binary column renders as uppercase hex, because casting raw bytes to
// text yields NULL and would collapse every such row onto one key. A
// composite key joins its parts with a comma, escaping any backslash or
// comma inside a part with a backslash first, so components that contain
// the delimiter still render distinctly.
//
// An empty Key is explained by MergeConflictError.KeyErrors: an entry
// there says the key is missing and why, and no entry means the row's
// primary key is genuinely the empty string.
type ConflictKey struct {
	Table string
	Key   string
}

// MergeConflictError reports that merging a run into its group collided
// with what the group accumulated since the fork. The group is left
// untouched and the run branch is left in place, so a later layer can
// park the conflict as a question and afterwards retry the merge or
// discard the run.
type MergeConflictError struct {
	Group  string
	Branch string
	Keys   []ConflictKey

	// KeyErrors says why a conflicted table carries no key, keyed by table
	// name. An entry matching ErrNoPrimaryKey means the table has no
	// primary key at all. Any other entry means deriving the key failed,
	// which is what a key column renamed on one side of the merge does. A
	// table with no entry rendered its keys, so an empty Key from such a
	// table is a primary key whose value really is empty.
	KeyErrors map[string]error
}

func (e *MergeConflictError) Error() string {
	parts := make([]string, len(e.Keys))
	for i, k := range e.Keys {
		switch err := e.KeyErrors[k.Table]; {
		case err == nil:
			parts[i] = k.Table + "/" + k.Key
		case errors.Is(err, ErrNoPrimaryKey):
			parts[i] = k.Table + " (no primary key)"
		default:
			parts[i] = k.Table + " (key unavailable: " + err.Error() + ")"
		}
	}
	return fmt.Sprintf("memory: merging %s into group %s conflicts on %s",
		e.Branch, e.Group, strings.Join(parts, ", "))
}

// noteKeyError records why table's conflict carries no key.
func (e *MergeConflictError) noteKeyError(table string, err error) {
	if e.KeyErrors == nil {
		e.KeyErrors = make(map[string]error)
	}
	e.KeyErrors[table] = err
}
