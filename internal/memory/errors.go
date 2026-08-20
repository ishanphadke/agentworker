package memory

import (
	"errors"
	"fmt"
	"strings"
)

// ErrRecordNotFound reports a record id that does not exist on the branch
// a read targeted.
var ErrRecordNotFound = errors.New("memory: record not found")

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

// ConflictKey names one row two branches edited incompatibly. Table is
// "blocks" or "records". Key is the block label or the record id.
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
}

func (e *MergeConflictError) Error() string {
	parts := make([]string, len(e.Keys))
	for i, k := range e.Keys {
		parts[i] = k.Table + "/" + k.Key
	}
	return fmt.Sprintf("memory: merging %s into group %s conflicts on %s",
		e.Branch, e.Group, strings.Join(parts, ", "))
}
