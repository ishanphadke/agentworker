package memory

// The app-wide system prompt of #68, which is the one thing this package
// stores that is not memory. It is trusted operator configuration rather
// than something an agent learned, so it travels the config path: the
// model runner reads it and places it in the system role, recording the
// read as a span. No memory tool ever returns it. #58 is what makes that
// non-negotiable, since channel content reaches a model node labelled as
// data and a system prompt is instructions by definition. Piping the
// prompt through load_memory and a channel would either demote it to
// data or carve out the sanctioned exception that defeats the whole
// contract.
//
// Two structural properties hold that boundary, and both are properties
// of where the prompt sits rather than of a check somewhere.
//
//   - The prompt lives in its own table, which no tool queries.
//     load_memory reads blocks and read_memory reads records, so no
//     argument to either can make one hand the prompt back as channel
//     data.
//   - update_memory writes the block and record tiers only, so it has no
//     path to this table however it is called. DefaultRules additionally
//     denies the prompt tier's surface at the permission chokepoint, so
//     an attempt is refused and spanned before any handler runs.
//
// The prompt lives on the default branch rather than on a group, because
// it is application-wide: one installation, one prompt. Groups fork from
// the default branch, so a group created after a prompt was set carries
// a copy of this table. That copy is inert, since nothing reads it there
// and no tool can write it.
//
// Editing is a human act. SetSystemPrompt is the whole of that path
// today, and it is reachable to a Go caller only: no subcommand calls
// it and there is no daemon, so nobody running a shipped binary can put
// a prompt in the table and the read path returns empty in practice.
// Editing gets its operator surface with agentworker-2v5's daemon API,
// writing this same table. It is deliberately not an agent's act: a
// writable prompt that loads into every run is a prompt-injection
// persistence vector with a distribution network.

import (
	"context"
	"database/sql"
	"fmt"
)

// promptTable holds the single app-wide prompt row, id 1. A table of its
// own rather than a reserved block label, because a block is exactly
// what load_memory returns and a reserved label would depend on that
// tool remembering to skip it.
const promptTable = "system_prompt"

// tierPrompt is the update_memory tier the prompt answers to on the
// permission surface, the third name alongside tierBlock and tierRecord.
// It is deliberately absent from the tool's tier enum: the tier exists
// so there is a canonical surface to deny, and the tool's own switch
// rejects it as unknown even where a rule set was rewritten to allow it.
const tierPrompt = "prompt"

// SystemPrompt returns the app-wide system prompt and the commit it was
// read at, the prompt empty when the store holds none. An installation
// that never set one is the ordinary case and not an error: the runner
// then sends no system message at all, and the request is the one it
// built before memory existed.
//
// The read is of the default branch's committed head, so a group's
// inherited copy of the table is never what answers and an uncommitted
// write is never visible. The commit is that head, resolved on the same
// connection under the store lock, so it is the version the content came
// from and a later read AS OF it returns the same content: the runner
// puts it on the read's span, which is what makes the prompt a node was
// sent recoverable afterwards. It is named even when no prompt is set,
// since "looked at this version and found nothing" is a different fact
// from "never looked".
func (s *Store) SystemPrompt(ctx context.Context) (content, commit string, err error) {
	err = s.withDB(ctx, func(conn *sql.Conn) error {
		if err := conn.QueryRowContext(ctx, "SELECT DOLT_HASHOF('HEAD')").Scan(&commit); err != nil {
			return fmt.Errorf("resolving the committed head: %w", err)
		}
		committed, err := promptTableCommitted(ctx, conn)
		if err != nil || !committed {
			return err
		}
		err = conn.QueryRowContext(ctx,
			"SELECT content FROM "+promptTable+" AS OF 'HEAD' WHERE id = 1").Scan(&content)
		if err == sql.ErrNoRows {
			return nil
		}
		return err
	})
	if err != nil {
		return "", "", fmt.Errorf("reading the system prompt: %w", err)
	}
	return content, commit, nil
}

// SetSystemPrompt stores content as the app-wide system prompt on the
// default branch as one Dolt commit, creating the table on first use.
// Writing the prompt the store already holds is a no-op rather than an
// empty commit, as every other write here is. Empty content clears the
// prompt without losing the history of what it was.
//
// This is the human edit path. No tool reaches it, and nothing an agent
// can call reaches it either.
func (s *Store) SetSystemPrompt(ctx context.Context, content string) (WriteResult, error) {
	var res WriteResult
	err := s.withDB(ctx, func(conn *sql.Conn) error {
		if err := useBranch(ctx, conn, defaultBranch); err != nil {
			return err
		}
		if err := resetHard(ctx, conn, defaultBranch); err != nil {
			return err
		}
		if _, err := conn.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS "+promptTable+
			" (id tinyint NOT NULL, content text NOT NULL, PRIMARY KEY (id))"); err != nil {
			return fmt.Errorf("creating the system prompt table: %w", err)
		}
		if _, err := conn.ExecContext(ctx,
			"REPLACE INTO "+promptTable+" (id, content) VALUES (1, ?)", content); err != nil {
			return fmt.Errorf("writing the system prompt: %w", err)
		}
		var err error
		res, err = commitIfChanged(ctx, conn, "set system prompt")
		return err
	})
	if err != nil {
		return WriteResult{}, err
	}
	return res, nil
}

// promptTableCommitted reports whether the prompt table exists in the
// committed state of the branch conn is pinned to. The AS OF is what
// makes this a question about HEAD rather than about the working set: a
// crash between SetSystemPrompt's CREATE TABLE and its commit leaves the
// table staged, and a guard that trusted the working set would then send
// the read at a table HEAD does not have. The next SetSystemPrompt's
// reset discards that leftover.
func promptTableCommitted(ctx context.Context, conn *sql.Conn) (bool, error) {
	names, err := queryStrings(ctx, conn, "SHOW TABLES AS OF 'HEAD'")
	if err != nil {
		return false, fmt.Errorf("listing committed tables: %w", err)
	}
	for _, n := range names {
		if n == promptTable {
			return true, nil
		}
	}
	return false, nil
}
