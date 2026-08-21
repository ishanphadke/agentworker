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
// Origin.Seq is deliberately zero on every tool write. The engine's step
// and span numbers never reach a tool handler (engine.ThreadID is the
// only call context the engine exposes), and deriving a sequence from
// anything that moves, like the run branch's commit count, would hand a
// crash replay a different key than the original write and defeat the
// idempotency the key exists for. With Seq constant the record id
// degrades to hash(thread, 0, content): replaying the same content in
// the same thread is structurally the same row and no-ops, which is the
// contract. The one behavior given up is that a thread can never hold
// two live records with byte-identical content, and the supersession
// model treats those as one belief anyway. Per-call trace linkage is not
// lost, it just lives outside the key: every update_memory call records
// an observability span under the same thread id, and the Dolt commit
// carries the thread and a timestamp.

import (
	"context"
	"fmt"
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
//     "label" (empty for a record), "id" (empty for a block), "commit"
//     (empty when the write was a no-op), "noop" (bool).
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

// LoadMemoryTool returns the load_memory tool over s: the deterministic
// bootstrap that returns a group's intro/ blocks and an index of what
// the group knows, as data on ChannelBlocks and ChannelIndex. Its
// Surface is the group name, so a scoped rule like "load_memory(g)"
// gates exactly one group's bootstrap.
func LoadMemoryTool(s *Store) tools.Tool {
	return tools.Tool{
		Name:        toolLoadMemory,
		Description: "Load a memory group's intro blocks and an index of what the group knows.",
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
				return nil, err
			}
			blocks, err := s.Blocks(ctx, group)
			if err != nil {
				return nil, err
			}
			records, err := s.liveRecordCount(ctx, group)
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
func ReadMemoryTool(search Searcher) tools.Tool {
	return tools.Tool{
		Name:        toolReadMemory,
		Description: "Search a memory group's archival records for entries relevant to a query.",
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
				return nil, err
			}
			query := stringArg(args, "query")
			if query == "" {
				return nil, fmt.Errorf("read_memory needs a query")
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
// fails with a *BlockLimitError, returned unwrapped so the caller can
// compact and retry.
func UpdateMemoryTool(s *Store) tools.Tool {
	return tools.Tool{
		Name:        toolUpdateMemory,
		Description: "Write one memory entry on the calling run's branch: an intro block (tier \"block\" with a label) or an archival record (tier \"record\", optionally superseding earlier records).",
		Parameters: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"group":   map[string]any{"type": "string", "description": "The memory group to write into."},
				"tier":    map[string]any{"type": "string", "enum": []any{tierBlock, tierRecord}},
				"label":   map[string]any{"type": "string", "description": "The block's label. Blocks only."},
				"content": map[string]any{"type": "string", "description": "What to store."},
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
			supersedes, err := stringsArg(args, "supersedes")
			if err != nil {
				return nil, err
			}
			switch tier {
			case tierBlock:
				if label == "" {
					return nil, fmt.Errorf("a block write needs a label")
				}
				if len(supersedes) > 0 {
					return nil, fmt.Errorf("supersedes applies to records, not blocks: a block is replaced by writing its label")
				}
			case tierRecord:
				if label != "" {
					return nil, fmt.Errorf("a record write has no label")
				}
			default:
				return nil, fmt.Errorf("unknown tier %q, want %q or %q", tier, tierBlock, tierRecord)
			}

			thread, ok := engine.ThreadID(ctx)
			if !ok {
				return nil, fmt.Errorf("update_memory outside an engine run: no thread id in context, and writes must land on the calling run's branch")
			}
			run, err := s.Fork(ctx, group, thread)
			if err != nil {
				return nil, err
			}
			origin := Origin{Thread: thread}

			var id string
			var res WriteResult
			if tier == tierBlock {
				res, err = s.PutBlock(ctx, run, origin, label, content)
			} else {
				id, res, err = s.PutRecord(ctx, run, origin, content, supersedes...)
			}
			if err != nil {
				return nil, err
			}
			return engine.Writes{
				ChannelWrite: map[string]any{
					"group":  group,
					"tier":   tier,
					"label":  label,
					"id":     id,
					"commit": res.Commit,
					"noop":   res.NoOp,
				},
			}, nil
		},
	}
}

// liveRecordCount counts the records on ref that have not been
// superseded. It lives here rather than in reads.go because only
// load_memory's index needs it.
func (s *Store) liveRecordCount(ctx context.Context, ref string) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	conn, err := s.db.Conn(ctx)
	if err != nil {
		return 0, err
	}
	defer conn.Close()
	if err := useBranch(ctx, conn, ref); err != nil {
		return 0, err
	}
	var n int
	if err := conn.QueryRowContext(ctx,
		"SELECT count(*) FROM records AS OF 'HEAD' WHERE superseded_by IS NULL").Scan(&n); err != nil {
		return 0, fmt.Errorf("counting records on %s: %w", ref, err)
	}
	return n, nil
}

// stringArg reads args[key] as a string, treating a missing or non-string
// value as empty so surfaces and validation see "" rather than "<nil>".
func stringArg(args map[string]any, key string) string {
	s, _ := args[key].(string)
	return s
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
