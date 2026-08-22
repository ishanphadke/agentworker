package functions

import (
	"fmt"
	"strings"

	"github.com/ishanphadke/agentworker/internal/engine"
)

// The two builtins the shipped ingest subgraph runs. Their write keys
// all carry an "ingest_" prefix, which is not decoration: a builtin's
// writes are hardcoded Go strings, and a subgraph's channel mapping
// rewrites only what a node reads, never what a builtin writes
// (agentworker-jws). A parent using builtin:ingest therefore has to
// declare these names verbatim, and the prefix is what keeps names it
// never chose from colliding with its own.

// maxChunkRunes bounds one chunk. It is a constant rather than an
// argument because a function node's args name channels and never
// literals, so a configurable size would cost the author a channel to
// hold it. Runes rather than bytes, so a document in a non-Latin script
// chunks the way an English one does.
const maxChunkRunes = 1500

// chunkDocument splits extracted document text into the units the rest
// of the ingest pipeline works on, one archival record per chunk. A
// blank line is the boundary, the cheapest that survives most document
// formats, and a paragraph over the budget is cut into pieces rather
// than passed whole to a model.
//
// It also writes the record tier, which is nothing to do with chunking.
// update_memory takes its tier as an argument, a tool node's args can
// only name channels, and the archival tier is not a choice this
// pipeline offers. So something inside the subgraph has to put that
// constant on a channel, and doing it here costs the author nothing. The
// alternative is a channel they declare and set themselves, for a value
// that was never theirs to pick.
func chunkDocument(args map[string]any) (engine.Writes, string, error) {
	text, err := argString(args, "text")
	if err != nil {
		return nil, "", err
	}

	// A document written on Windows or lifted out of a PDF separates its
	// paragraphs with \r\n\r\n, which a \n\n boundary does not see. Left
	// alone the whole document arrives as one paragraph and gets cut blind
	// every maxChunkRunes runes, mid-sentence, which is precisely the input
	// this pipeline exists to handle (agentworker-6us).
	text = strings.ReplaceAll(text, "\r\n", "\n")

	var chunks []any
	for _, para := range strings.Split(text, "\n\n") {
		para = strings.TrimSpace(para)
		if para == "" {
			continue
		}
		for _, piece := range splitRunes(para, maxChunkRunes) {
			chunks = append(chunks, piece)
		}
	}
	if len(chunks) == 0 {
		return nil, "", fmt.Errorf("the document has no text to ingest")
	}
	return engine.Writes{"ingest_chunks": chunks, "ingest_tier": "record"}, "chunked", nil
}

// splitRunes cuts s into pieces of at most n runes, counting runes so a
// cut never lands inside a multi-byte character and hands a model a
// broken one.
func splitRunes(s string, n int) []string {
	r := []rune(s)
	if len(r) <= n {
		return []string{s}
	}
	var out []string
	for len(r) > n {
		out = append(out, string(r[:n]))
		r = r[n:]
	}
	if len(r) > 0 {
		out = append(out, string(r))
	}
	return out
}

// nextChunk hands the pipeline the chunk the cursor points at and
// advances it, routing "done" once the cursor is past the last one. It
// is the cycle-plus-counter shape internal/engine/DESIGN.md names as the
// format's only loop. chunks and cursor are both explicit arguments,
// because a function reads only the channels it is given and has no way
// to see how many times its own node has run.
//
// The cursor write is a delta, so its channel has to use the add
// reducer. Under replace the cursor would pin at 1 and the loop would
// re-ingest the second chunk until the run hit engine.DefaultMaxSteps.
// Builtins() declares the kind and engine.ValidateContracts is what
// catches the pairing.
func nextChunk(args map[string]any) (engine.Writes, string, error) {
	chunks, err := argSlice(args, "chunks")
	if err != nil {
		return nil, "", err
	}
	cursor, err := argInt(args, "cursor")
	if err != nil {
		return nil, "", err
	}
	if cursor < 0 {
		return nil, "", fmt.Errorf("cursor is %d, want a position at or after the first chunk", cursor)
	}
	if cursor >= len(chunks) {
		return nil, "done", nil
	}
	chunk, ok := chunks[cursor].(string)
	if !ok {
		return nil, "", fmt.Errorf("chunk %d is %T, want a string", cursor, chunks[cursor])
	}
	return engine.Writes{"ingest_chunk": chunk, "ingest_cursor": 1}, "chunk", nil
}
