package memory

// The three memory tools of #68, as ordinary tools.Tool values. The
// composition root constructs them over a Store (and a Searcher for
// read_memory), registers them in the shared registry, and layers
// DefaultRules into the RuleSet it hands the ToolRunner. Nothing here
// registers or self-authorizes anything.
//
// The read tools serve the group branch: what a group knows is what has
// merged. A run's own unmerged writes stay readable through the store API
// with the run branch as ref, but the tools never resolve run branches
// for reads, so run isolation stays symmetric with checkpoints. Writes
// land on the calling thread's run branch via Fork, which is idempotent,
// so every write may ensure its branch exists. Completing a run, merging
// its branch on success or discarding it on failure, is the composition
// root's job and no tool's.
//
// What a call gets wrong is kept separate from what the store gets
// wrong. An argument these tools will not take, a group nothing
// created, an id already superseded, a block over its limit: each comes
// back as a tools.ArgumentError, which internal/agents reports to the
// model as that call's result so the loop can write something else, and
// which a tool node fails on like any other error, since its arguments
// come from channels and nothing in the run can choose again. A store
// that will not answer, a searcher nobody wired, a call made outside a
// run: none of those is the caller's to fix, so each stays fatal.
// callerError draws the line, and draws it on the store's own types
// rather than on any error's text.
//
// Origin.Seq is the caller's, and zero unless the call supplies one. The
// engine's step and span numbers never reach a tool handler
// (engine.ThreadID is the only call context the engine exposes), and
// deriving a sequence from anything that moves, like the run branch's
// commit count, would hand a crash replay a different key than the
// original write and defeat the idempotency the key exists for. So the
// sequence arrives the way content does, as an argument resolved from a
// channel: a replay resolves it from the same restored state and
// re-derives the same key, because the value is checkpointed run state
// rather than a fact about when the write ran.
//
// That is the precondition on the argument. seq has to be a function of
// the write's position in the run. A graph's own loop cursor is one. A
// clock, a retry count, or anything the graph does not checkpoint is
// not, and passing one of those buys record separation at the price of
// the crash story.
//
// Supplying nothing leaves the id at hash(thread, 0, content), which is
// what every tool write was before the argument existed: replaying the
// same content in the same thread is structurally the same row and
// no-ops, which is the contract. What a constant sequence costs is that
// a thread cannot hold two live records with byte-identical content. The
// supersession model treats those as one belief, which is right for an
// agent asserting the same thing twice and wrong for a pipeline writing
// one record per chunk of a document, where a repeated boilerplate
// clause then loses every repeat but the first (agentworker-1q5). That
// pipeline passes seq, and identical extractions at two positions stay
// two records.
//
// Per-call trace linkage is not in the key either way: every
// update_memory call records an observability span under the same thread
// id, and the Dolt commit carries the thread, the sequence and a
// timestamp.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/tools"
)

// The channels the memory tools write. A graph using a memory tool
// declares the tool's channels in its state, typed as noted, and wires
// downstream nodes to them. Payload shapes:
//
//   - ChannelBlocks (object): label to content for every intro/ block on
//     the group, exactly as stored.
//   - ChannelIndex (object): "group" (string), "blocks" (array of the
//     block labels), "records" (integer count of live archival records).
//     An index of what the group knows, cheap enough to load every run
//     because it grows with the number of blocks, never with stored
//     records.
//   - ChannelResults (array): one object per matching record, keys "id",
//     "content", "thread", "seq", "created_at" (RFC 3339).
//   - ChannelWrite (object): the write receipt, keys "group", "tier",
//     "label" (empty for a record), "id" (empty for a block),
//     "supersedes" (the ids this write superseded, empty for a block),
//     "commit", "noop" (bool). "commit" names a Dolt commit whose state
//     carries the write: the last commit this call created, or, when
//     "noop" is true, the run branch's head, whose committed state
//     already held an identical write (see UpdateMemoryTool).
//
// One writer per channel per super-step. Declared with a bare type these
// channels get the replace reducer, and replace refuses two writers in
// one step: the engine surfaces the collision as a step-level merge
// error, which bypasses per-node error routes and fails the whole run.
// For update_memory that failure comes after the colliding calls' Dolt
// commits already landed on the run branch, where the composition root's
// discard-on-failure then erases them. A graph that fans several nodes
// of one memory tool into one super-step must instead declare that
// tool's channels with the append reducer, for the write tool
// "memory_write: { type: array, reducer: append }". That is the
// supported fan-out pattern: the channel then carries an array with one
// payload per call, in node-id order. For ChannelResults, itself an
// array, append concatenates the calls' results into one flat array
// rather than nesting them.
//
// Each tool declares these channels as tools.Tool.Channels, so
// "agentworker agent validate" rejects the replace-channel fan-out
// before anything runs, naming both nodes and the channel. "agent run"
// does not yet make that check and still meets the failure at the merge
// barrier, which is why the paragraph above describes it.
//
// Everything here is data in #58's sense: nothing a memory tool returns
// is ever placed as instructions. The app-wide system prompt is
// explicitly not served by these tools; the runner delivers it on the
// config path.
const (
	ChannelBlocks  = "memory_blocks"
	ChannelIndex   = "memory_index"
	ChannelResults = "memory_results"
	ChannelWrite   = "memory_write"
)

const (
	toolLoadMemory   = "load_memory"
	toolReadMemory   = "read_memory"
	toolUpdateMemory = "update_memory"

	tierBlock  = "block"
	tierRecord = "record"
)

// readMemoryLimit bounds how many records one read_memory call may pull
// into context. Recall enters the context window only through this tool,
// and an unbounded result list would let one broad query undo the
// flat-context property the tier split exists for.
const readMemoryLimit = 20

// Searcher is what read_memory needs from the search slice: the live
// records on group relevant to query, best first, at most limit of them.
// It is declared on the consuming side so this slice neither imports nor
// waits on search internals; the search slice's method on *Store
// satisfies it at composition time, through a trivial adapter if the
// signatures drift.
type Searcher interface {
	Search(ctx context.Context, group, query string, limit int) ([]Record, error)
}

// Embedder is what update_memory needs to embed a record at write time:
// one vector for one text, from the model the store's embedding index
// names. It is declared on the consuming side for the same reason
// Searcher is, and internal/models' embeddings client meets it through a
// trivial adapter at composition, since that client is told which model
// to send and answers with a whole batch result.
type Embedder interface {
	Embed(ctx context.Context, text string) ([]float32, error)
}

// LoadMemoryTool returns the load_memory tool over s: the deterministic
// bootstrap that returns a group's intro/ blocks and an index of what
// the group knows, as data on ChannelBlocks and ChannelIndex. Both come
// from one Snapshot read, so the index cannot mix two group heads when a
// merge lands mid-bootstrap. Its Surface is the group name, so a scoped
// rule like "load_memory(g)" gates exactly one group's bootstrap.
//
// One load_memory node per super-step: a second collides on the
// replace-reduced ChannelBlocks and ChannelIndex and fails the run at
// the merge barrier. The channel docs above carry the failure mode and
// the append-reducer fan-out pattern.
func LoadMemoryTool(s *Store) tools.Tool {
	return tools.Tool{
		Name:        toolLoadMemory,
		Description: "Load a memory group's intro blocks and an index of what the group knows.",
		Channels:    []string{ChannelBlocks, ChannelIndex},
		Repeatable:  true,
		Parameters: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"group": map[string]any{"type": "string", "description": "The memory group to load."},
			},
			"required": []any{"group"},
		},
		Surface: func(args map[string]any) string {
			return stringArg(args, "group")
		},
		Handler: func(ctx context.Context, args map[string]any) (engine.Writes, error) {
			group := stringArg(args, "group")
			if err := validateGroup(group); err != nil {
				return nil, tools.Invalid(err)
			}
			blocks, records, err := s.Snapshot(ctx, group)
			if err != nil {
				return nil, err
			}
			byLabel := make(map[string]any, len(blocks))
			labels := make([]any, 0, len(blocks))
			for _, b := range blocks {
				byLabel[b.Label] = b.Content
				labels = append(labels, b.Label)
			}
			return engine.Writes{
				ChannelBlocks: byLabel,
				ChannelIndex: map[string]any{
					"group":   group,
					"blocks":  labels,
					"records": records,
				},
			}, nil
		},
	}
}

// ReadMemoryTool returns the read_memory tool over search: recall by
// query over a group's archival records, as data on ChannelResults. Its
// Surface is the query text per #68's table, so rules can gate what is
// asked but not which group answers; see DefaultRules for what that
// means for scoping.
//
// One read_memory node per super-step unless the graph declares
// ChannelResults with the append reducer. The channel docs above carry
// the failure mode and the fan-out pattern.
func ReadMemoryTool(search Searcher) tools.Tool {
	return tools.Tool{
		Name:        toolReadMemory,
		Description: "Search a memory group's archival records for entries relevant to a query.",
		Channels:    []string{ChannelResults},
		Repeatable:  true,
		Parameters: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"group": map[string]any{"type": "string", "description": "The memory group to search."},
				"query": map[string]any{"type": "string", "description": "What to look for."},
			},
			"required": []any{"group", "query"},
		},
		Surface: func(args map[string]any) string {
			return stringArg(args, "query")
		},
		Handler: func(ctx context.Context, args map[string]any) (engine.Writes, error) {
			if search == nil {
				return nil, fmt.Errorf("read_memory has no searcher wired")
			}
			group := stringArg(args, "group")
			if err := validateGroup(group); err != nil {
				return nil, tools.Invalid(err)
			}
			query := stringArg(args, "query")
			if query == "" {
				return nil, tools.Invalidf("read_memory needs a query")
			}
			recs, err := search.Search(ctx, group, query, readMemoryLimit)
			if err != nil {
				return nil, err
			}
			results := make([]any, 0, len(recs))
			for _, r := range recs {
				results = append(results, map[string]any{
					"id":         r.ID,
					"content":    r.Content,
					"thread":     r.Thread,
					"seq":        r.Seq,
					"created_at": r.CreatedAt.UTC().Format(time.RFC3339Nano),
				})
			}
			return engine.Writes{ChannelResults: results}, nil
		},
	}
}

// UpdateMemoryTool returns the update_memory tool over s. Its Surface is
// group/tier/label for a block and group/tier for a record, the
// canonical forms scoped rules match ("update_memory(research/block/*)",
// "update_memory(research/record)"). The surface is built from the raw
// arguments and the handler re-validates every name before touching the
// store, so the store's validation, not the surface, is the integrity
// boundary.
//
// The write lands on the calling thread's run branch, forked off the
// group on first use, and reaches the group only when the composition
// root merges the run. A block write over its label's character limit
// fails with a *BlockLimitError, marked as a bad argument so an agent
// loop is told to compact and retry rather than the run dying on it,
// and still matchable by errors.As for a caller that wants the sizes
// (see callerError).
//
// One update_memory node per super-step unless the graph declares
// ChannelWrite with the append reducer: receipts colliding on a replace
// channel fail the run at the merge barrier after every colliding call's
// Dolt commit already landed. The channel docs above carry the failure
// mode and the supported fan-out pattern.
//
// A no-op write reports the branch state that makes it a no-op. The
// store reports NoOp only when the run branch's committed state already
// carries an identical write, which is what an engine step re-run
// produces when its earlier attempt committed and was then discarded, a
// sibling node parking mid-step being the common cause. The receipt then
// carries noop:true and the run branch's head commit, because commit:""
// would deny a write the branch demonstrably holds. The head is read
// after the write call returns, so under concurrent writers it may name
// a later commit on the branch: a commit whose state carries the write,
// not necessarily the one that introduced it.
//
// A record write takes an optional seq, this write's position in the
// run, which joins the thread and the content in the record's
// idempotency key. Absent it is zero, which is what every write was
// before. The header of this file carries what a caller has to hold true
// of the value it passes, and why a run that writes many records from
// one thread has to pass one.
//
// embed is optional, and it is what joins the model layer's embeddings
// client to the vector tier. Wired, a record write stores the record's
// vector on the same branch, so the record is findable by SearchVector
// as soon as it is written. Nil is the keyword-only wiring every store
// had before, and records without vectors stay legal either way, which
// is why nil is a composition choice rather than a defect. Blocks are
// never embedded: the vector tier indexes records, and the intro tier is
// read whole.
//
// Wiring an embedder over a store whose embedding index was never
// established is a composition mistake, not a degradation mode, and
// writeRecord refuses every record write with ErrNoEmbeddingIndex rather
// than writing one. The refusal is per-write because this constructor
// has neither a context to read the store with nor an error to return,
// so the check cannot happen here. A composition root that wants to fail
// at startup asks the store itself, the way cmd/agentworker does before
// building the embedder it passes.
func UpdateMemoryTool(s *Store, embed Embedder) tools.Tool {
	return tools.Tool{
		Name:        toolUpdateMemory,
		Description: "Write one memory entry on the calling run's branch: an intro block (tier \"block\" with a label) or an archival record (tier \"record\", optionally superseding earlier records).",
		Channels:    []string{ChannelWrite},
		Parameters: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"group":   map[string]any{"type": "string", "description": "The memory group to write into."},
				"tier":    map[string]any{"type": "string", "enum": []any{tierBlock, tierRecord}},
				"label":   map[string]any{"type": "string", "description": "The block's label. Blocks only."},
				"content": map[string]any{"type": "string", "description": "What to store."},
				"seq": map[string]any{
					"type":        "integer",
					"description": "This write's position in the run, defaulting to 0. Two writes of identical content in one run need different positions to stay two records.",
				},
				"supersedes": map[string]any{
					"type":        "array",
					"items":       map[string]any{"type": "string"},
					"description": "Ids of live records this record replaces. Records only.",
				},
			},
			"required": []any{"group", "tier", "content"},
		},
		Surface: func(args map[string]any) string {
			surface := stringArg(args, "group") + "/" + stringArg(args, "tier")
			if label := stringArg(args, "label"); label != "" {
				surface += "/" + label
			}
			return surface
		},
		Handler: func(ctx context.Context, args map[string]any) (engine.Writes, error) {
			group := stringArg(args, "group")
			tier := stringArg(args, "tier")
			label := stringArg(args, "label")
			content := stringArg(args, "content")
			if err := validateGroup(group); err != nil {
				return nil, tools.Invalid(err)
			}
			supersedes, err := stringsArg(args, "supersedes")
			if err != nil {
				return nil, tools.Invalid(err)
			}
			seq, err := intArg(args, "seq")
			if err != nil {
				return nil, tools.Invalid(err)
			}
			// One switch owns each tier: its arm both validates the
			// tier's shape and binds the store call that executes it, so
			// a future tier cannot validate one shape and execute
			// another. Validation stays ahead of the thread check and the
			// fork, so a malformed call remains a cheap deterministic
			// error rather than a branch.
			var write func(ctx context.Context, run Run, o Origin) (string, WriteResult, error)
			switch tier {
			case tierBlock:
				if label == "" {
					return nil, tools.Invalidf("a block write needs a label")
				}
				if len(supersedes) > 0 {
					return nil, tools.Invalidf("supersedes applies to records, not blocks: a block is replaced by writing its label")
				}
				write = func(ctx context.Context, run Run, o Origin) (string, WriteResult, error) {
					res, err := s.PutBlock(ctx, run, o, label, content)
					return "", res, err
				}
			case tierRecord:
				if label != "" {
					return nil, tools.Invalidf("a record write has no label")
				}
				write = func(ctx context.Context, run Run, o Origin) (string, WriteResult, error) {
					return writeRecord(ctx, s, embed, run, o, content, supersedes)
				}
			default:
				return nil, tools.Invalidf("unknown tier %q, want %q or %q", tier, tierBlock, tierRecord)
			}

			thread, ok := engine.ThreadID(ctx)
			if !ok {
				return nil, fmt.Errorf("update_memory outside an engine run: no thread id in context, and writes must land on the calling run's branch")
			}
			run, err := s.Fork(ctx, group, thread)
			if err != nil {
				return nil, callerError(err)
			}

			id, res, err := write(ctx, run, Origin{Thread: thread, Seq: seq})
			if err != nil {
				return nil, callerError(err)
			}
			commit := res.Commit
			if res.NoOp {
				// The branch's committed state already carries this
				// write, so the receipt names the head that carries it
				// rather than an empty commit that reads as "nothing
				// landed"; see the doc on UpdateMemoryTool.
				commit, err = s.headCommit(ctx, run.Branch)
				if err != nil {
					return nil, err
				}
			}
			// The ids go back on the receipt because an agent loop's
			// only other way to learn what it has superseded is to
			// search, and the read tools serve the group branch, where
			// this write has not landed: a record superseded a moment
			// ago still comes back live, and naming it again fails.
			// Saying so in the receipt is what lets a loop keep track of
			// its own writes without reading state it cannot see (see
			// consolidate.go).
			spent := make([]any, 0, len(supersedes))
			for _, old := range supersedes {
				spent = append(spent, old)
			}
			return engine.Writes{
				ChannelWrite: map[string]any{
					"group":      group,
					"tier":       tier,
					"label":      label,
					"id":         id,
					"supersedes": spent,
					"commit":     commit,
					"noop":       res.NoOp,
				},
			}, nil
		},
	}
}

// callerError marks the store failures update_memory's caller can do
// something about, so a loop that named a group nothing created, an id
// already superseded, or a block over its limit is told to write
// something else rather than the run dying on it. internal/agents
// reports one back to the model as that call's result. A tool node,
// whose arguments come from channels and cannot be chosen again, fails
// on it as before.
//
// Only the failures the store gives a type or a sentinel of its own are
// marked. What it reports as prose is a store failure until whoever
// wrote it says otherwise, which is the division tools.ArgumentError
// draws and the reason nothing here reads a message to decide. The
// chain is kept, so a caller matching the store's own type still finds
// it.
func callerError(err error) error {
	var limit *BlockLimitError
	var superseded *AlreadySupersededError
	var bad *BadWriteError
	switch {
	case errors.As(err, &limit), errors.As(err, &superseded), errors.As(err, &bad),
		errors.Is(err, ErrRecordNotFound), errors.Is(err, ErrUnknownGroup):
		return tools.Invalid(err)
	}
	return err
}

// writeRecord performs update_memory's record write: the record, and its
// embedding when an embedder is wired.
//
// The precondition, when embed is non-nil, is that the store has an
// embedding index: the vector tier's identity, established once by
// EnsureEmbeddingIndex, is what PutRecordEmbedding writes against. An
// embedder wired over a store that has none is a composition mistake
// that no write can recover from, so it is checked here, on the branch
// being written, before anything is committed. Checking it after the
// record write is what agentworker-4kd was: the call failed every time
// and left a bare record on the run branch each time it did.
//
// The vector is computed before the record is written, and a failure at
// either step fails the whole call rather than degrading to a
// keyword-only write. Degrading would be the worse failure by far. A
// corpus half of whose records never got vectors looks healthy and
// answers recall with silence about exactly the records that are
// missing, which is the same silence rebuildFulltext exists to prevent.
// Failing is cheap because the write rides the run branch: the
// composition root discards that branch when the run fails, so a record
// committed a moment before the embedding failed never reaches the
// group. Embedding first is what narrows the window between the two
// commits to a store-local failure, and a replay heals even that, since
// it writes the vector again over the record the dead attempt left bare.
//
// Routing the node's error is not a degradation mode, and nothing here
// offers one. With an error route on the node, both failures end in a
// run that exits successfully and reports nothing:
//
//   - An unreachable embedder leaves no record at all. That is a
//     silently dropped write, not a keyword-only one.
//   - A dimension mismatch merges a bare record the vector tier can
//     never see, which is the half-embedded corpus the ordering above
//     exists to prevent.
//
// The receipt channel is empty in both cases, so the graph cannot learn
// what landed, and an error route carries no type, so it cannot tell the
// two apart either. A real degradation mode needs a query for records
// with no vector before it can exist at all, tracked as
// agentworker-78h.
//
// The result carries the later of the two commits, so the receipt still
// names a commit whose state holds the whole write. Two no-ops report a
// no-op, which is what replaying a write that fully landed produces.
func writeRecord(ctx context.Context, s *Store, embed Embedder, run Run, o Origin, content string, supersedes []string) (string, WriteResult, error) {
	if embed == nil {
		return s.PutRecord(ctx, run, o, content, supersedes...)
	}
	if err := s.requireEmbeddingIndex(ctx, run.Branch); err != nil {
		return "", WriteResult{}, err
	}
	vec, err := embed.Embed(ctx, content)
	if err != nil {
		return "", WriteResult{}, fmt.Errorf("embedding the record: %w", err)
	}
	id, res, err := s.PutRecord(ctx, run, o, content, supersedes...)
	if err != nil {
		return "", WriteResult{}, err
	}
	stored, err := s.PutRecordEmbedding(ctx, run, o, id, vec)
	if err != nil {
		return "", WriteResult{}, err
	}
	if !stored.NoOp {
		res = stored
	}
	return id, res, nil
}

// requireEmbeddingIndex fails with ErrNoEmbeddingIndex unless ref
// carries an embedding index identity. It reads the identity where
// PutRecordEmbedding reads it, on the branch being written, because a
// crashed migration can leave one branch stamped and another not, and
// the branch the write lands on is the one whose answer decides that
// write. Only writeRecord's precondition needs it, so it lives here
// beside that caller for the reason headCommit does.
func (s *Store) requireEmbeddingIndex(ctx context.Context, ref string) error {
	return s.withRef(ctx, ref, func(conn *sql.Conn) error {
		_, ok, err := readEmbeddingIndex(ctx, conn)
		if err != nil {
			return err
		}
		if !ok {
			return ErrNoEmbeddingIndex
		}
		return nil
	})
}

// headCommit returns the commit hash at ref's head. It lives here rather
// than in reads.go because only update_memory's no-op receipt needs it;
// see the doc on UpdateMemoryTool for what the head means there.
func (s *Store) headCommit(ctx context.Context, ref string) (string, error) {
	var hash string
	err := s.withRef(ctx, ref, func(conn *sql.Conn) error {
		if err := conn.QueryRowContext(ctx,
			"SELECT commit_hash FROM dolt_log LIMIT 1").Scan(&hash); err != nil {
			return fmt.Errorf("reading head of %s: %w", ref, err)
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	return hash, nil
}

// stringArg reads args[key] as a string, treating a missing or non-string
// value as empty so surfaces and validation see "" rather than "<nil>".
func stringArg(args map[string]any, key string) string {
	s, _ := args[key].(string)
	return s
}

// intArg reads args[key] as a position: a whole number of zero or more,
// with absence meaning zero.
//
// One number reaches a handler in more than one shape: an integer
// channel holds an int, and the same value read back through a JSON
// checkpoint or handed over by a model's tool call is a float64. The
// three accepted here are the ones the engine's own arithmetic accepts,
// so a position means the same thing on both sides of the call.
//
// A fractional, negative or oversized value is an error rather than
// something rounded or wrapped, because this number goes into a record's
// identity and a silently adjusted key is one nobody can reproduce.
func intArg(args map[string]any, key string) (int, error) {
	v, ok := args[key]
	if !ok || v == nil {
		return 0, nil
	}
	var n int
	switch t := v.(type) {
	case int:
		n = t
	case int64:
		n = int(t)
	case float64:
		if t != math.Trunc(t) {
			return 0, fmt.Errorf("argument %s: want a whole number, got %v", key, t)
		}
		// The ceiling is exclusive because math.MaxInt rounds up on its
		// way to a float64, so an inclusive bound would admit one value
		// no int can hold. internal/functions' argInt bounds the same
		// conversion the same way.
		if t < 0 || t >= math.MaxInt {
			return 0, fmt.Errorf("argument %s: want a position from 0 up, got %v", key, t)
		}
		n = int(t)
	default:
		return 0, fmt.Errorf("argument %s: want an integer position, got %T", key, v)
	}
	if n < 0 {
		return 0, fmt.Errorf("argument %s: want a position from 0 up, got %d", key, n)
	}
	return n, nil
}

// stringsArg reads args[key] as a list of strings. Channels type lists as
// []any, so that is the accepted shape, and absence is an empty list.
func stringsArg(args map[string]any, key string) ([]string, error) {
	v, ok := args[key]
	if !ok || v == nil {
		return nil, nil
	}
	list, ok := v.([]any)
	if !ok {
		return nil, fmt.Errorf("argument %s: want a list of record ids, got %T", key, v)
	}
	out := make([]string, 0, len(list))
	for _, e := range list {
		s, ok := e.(string)
		if !ok {
			return nil, fmt.Errorf("argument %s: want record ids as strings, got %T", key, e)
		}
		out = append(out, s)
	}
	return out, nil
}
