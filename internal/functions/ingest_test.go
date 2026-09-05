package functions

import (
	"reflect"
	"strings"
	"testing"

	"github.com/ishanphadke/agentworker/internal/engine"
)

// Chunking is what decides how many records one document becomes, so the
// boundary has to be the one the pipeline's doc promises. A blank line
// separates chunks, and whitespace between them is not a chunk of its own.
func TestChunkDocumentSplitsOnBlankLines(t *testing.T) {
	writes, route, err := chunkDocument(map[string]any{
		"text": "first clause\n\n\n  \n\nsecond clause\n\nthird clause",
	})
	if err != nil {
		t.Fatalf("chunkDocument: %v", err)
	}
	if route != "chunked" {
		t.Errorf("route = %q, want %q", route, "chunked")
	}
	chunks, ok := writes["ingest_chunks"].([]any)
	if !ok {
		t.Fatalf("ingest_chunks is %T, want an array", writes["ingest_chunks"])
	}
	if len(chunks) != 3 {
		t.Errorf("got %d chunks, want 3: %v", len(chunks), chunks)
	}
	// The tier is a constant of this pipeline that a tool node's args
	// cannot name, so the chunk step is what puts it on a channel.
	if writes["ingest_tier"] != "record" {
		t.Errorf("ingest_tier = %v, want %q: update_memory reads its tier from a channel", writes["ingest_tier"], "record")
	}
}

// A document written on Windows or extracted from a PDF ends its lines
// with \r\n, so its paragraph boundary is \r\n\r\n. Missing that boundary
// is not a cosmetic loss: the document arrives as one paragraph and is cut
// blind at the rune budget instead, mid-sentence, which is the failure
// this pipeline exists to avoid.
func TestChunkDocumentSplitsACRLFDocument(t *testing.T) {
	writes, _, err := chunkDocument(map[string]any{
		"text": "Clause one.\r\n\r\nClause two.\r\n\r\nClause three.",
	})
	if err != nil {
		t.Fatalf("chunkDocument: %v", err)
	}
	chunks, _ := writes["ingest_chunks"].([]any)
	if len(chunks) != 3 {
		t.Fatalf("got %d chunks, want 3: %q", len(chunks), chunks)
	}
	for i, want := range []string{"Clause one.", "Clause two.", "Clause three."} {
		if chunks[i] != want {
			t.Errorf("chunk %d is %q, want %q: a stray carriage return rides into the record", i, chunks[i], want)
		}
	}
}

// The rest of the boundary cases a real corpus mixes together. Chunking
// decides how many records one document becomes, so a boundary it misses
// is a record that never exists, and one it invents is an empty record.
func TestChunkDocumentParagraphBoundaryCases(t *testing.T) {
	cases := []struct {
		name string
		text string
		want []string
	}{
		// Two sources concatenated, or a CRLF file edited on a Unix
		// machine. Each boundary has to count on its own terms rather than
		// the document having to pick one convention throughout.
		{
			name: "mixed CRLF and LF boundaries",
			text: "First.\r\n\r\nSecond.\n\nThird.\r\n\nFourth.",
			want: []string{"First.", "Second.", "Third.", "Fourth."},
		},
		// A single line break wraps a paragraph, it does not end one, and
		// normalizing must not leave a carriage return inside the record.
		{
			name: "CRLF wrapping inside one paragraph",
			text: "One clause,\r\nwrapped across two lines.",
			want: []string{"One clause,\nwrapped across two lines."},
		},
		{
			name: "no paragraph break at all",
			text: "A single unbroken sentence.",
			want: []string{"A single unbroken sentence."},
		},
		// A trailing boundary ends the last chunk. It must not open an
		// empty one: an empty record is indistinguishable from a real chunk
		// that ingested as nothing.
		{
			name: "trailing LF break",
			text: "First.\n\nSecond.\n\n",
			want: []string{"First.", "Second."},
		},
		{
			name: "trailing CRLF break",
			text: "First.\r\n\r\nSecond.\r\n\r\n",
			want: []string{"First.", "Second."},
		},
		{
			name: "leading CRLF break",
			text: "\r\n\r\nFirst.\r\n\r\nSecond.",
			want: []string{"First.", "Second."},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			writes, route, err := chunkDocument(map[string]any{"text": tc.text})
			if err != nil {
				t.Fatalf("chunkDocument: %v", err)
			}
			if route != "chunked" {
				t.Errorf("route = %q, want %q", route, "chunked")
			}
			got, _ := writes["ingest_chunks"].([]any)
			want := make([]any, len(tc.want))
			for i, w := range tc.want {
				want[i] = w
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("chunks = %#v, want %#v", got, want)
			}
		})
	}
}

// A CRLF document chunks identically to the LF spelling of the same text,
// which is agentworker-6us's acceptance criterion stated directly: the
// line-ending convention a file was authored under must not change how
// many records it becomes.
func TestChunkDocumentCRLFMatchesLF(t *testing.T) {
	const lf = "Clause one.\n\nClause two.\nStill clause two.\n\nClause three."
	crlfWrites, _, err := chunkDocument(map[string]any{
		"text": strings.ReplaceAll(lf, "\n", "\r\n"),
	})
	if err != nil {
		t.Fatalf("chunkDocument(CRLF): %v", err)
	}
	lfWrites, _, err := chunkDocument(map[string]any{"text": lf})
	if err != nil {
		t.Fatalf("chunkDocument(LF): %v", err)
	}
	if !reflect.DeepEqual(crlfWrites, lfWrites) {
		t.Errorf("CRLF chunked to %#v, LF to %#v: the two spellings must agree", crlfWrites["ingest_chunks"], lfWrites["ingest_chunks"])
	}
}

// A paragraph over the budget is cut rather than handed to a model whole,
// and the cut counts runes, so a multi-byte character is never split in
// half on its way into a record.
func TestChunkDocumentCutsAnOversizedParagraphOnRuneBoundaries(t *testing.T) {
	para := strings.Repeat("é", maxChunkRunes+10)
	writes, _, err := chunkDocument(map[string]any{"text": para})
	if err != nil {
		t.Fatalf("chunkDocument: %v", err)
	}
	chunks := writes["ingest_chunks"].([]any)
	if len(chunks) != 2 {
		t.Fatalf("got %d chunks, want 2", len(chunks))
	}
	var rejoined strings.Builder
	for i, c := range chunks {
		s, ok := c.(string)
		if !ok {
			t.Fatalf("chunk %d is %T, want a string", i, c)
		}
		if n := len([]rune(s)); n > maxChunkRunes {
			t.Errorf("chunk %d holds %d runes, over the %d budget", i, n, maxChunkRunes)
		}
		if strings.ContainsRune(s, '�') {
			t.Errorf("chunk %d holds a replacement character, so a cut landed inside a rune", i)
		}
		rejoined.WriteString(s)
	}
	if rejoined.String() != para {
		t.Error("the chunks do not rejoin to the paragraph, so cutting lost or duplicated text")
	}
}

// An empty document is a failure rather than an ingestion of nothing. A
// run that quietly stores no records and reports success is the outcome
// the whole pipeline exists to avoid.
func TestChunkDocumentRefusesAnEmptyDocument(t *testing.T) {
	for _, text := range []string{"", "   \n\n\t\n"} {
		if _, _, err := chunkDocument(map[string]any{"text": text}); err == nil {
			t.Errorf("chunkDocument(%q) succeeded, want an error", text)
		}
	}
}

// The loop's contract: hand out the chunk the cursor names, advance by
// one, and say "done" once past the end. The advance is a delta, so its
// channel must use the add reducer, which is what Builtins declares and
// engine.ValidateContracts enforces.
func TestNextChunkWalksTheChunksOnceEach(t *testing.T) {
	chunks := []any{"a", "b"}
	var seen []string
	for cursor := 0; ; cursor++ {
		writes, route, err := nextChunk(map[string]any{"chunks": chunks, "cursor": cursor})
		if err != nil {
			t.Fatalf("nextChunk at %d: %v", cursor, err)
		}
		if route == "done" {
			if cursor != len(chunks) {
				t.Errorf("done at cursor %d, want %d", cursor, len(chunks))
			}
			break
		}
		if route != "chunk" {
			t.Fatalf("route = %q, want chunk or done", route)
		}
		if writes["ingest_cursor"] != 1 {
			t.Errorf("ingest_cursor write = %v, want the delta 1: under a replace reducer the loop would never end", writes["ingest_cursor"])
		}
		s, _ := writes["ingest_chunk"].(string)
		seen = append(seen, s)
		if cursor > len(chunks) {
			t.Fatal("the loop did not end")
		}
	}
	if strings.Join(seen, ",") != "a,b" {
		t.Errorf("walked %v, want each chunk once in order", seen)
	}
}

// A checkpoint round-trip turns the cursor into a float64, and a resumed
// ingestion has to carry on from where it stopped rather than restarting.
func TestNextChunkAcceptsACursorThatRoundTrippedThroughJSON(t *testing.T) {
	writes, route, err := nextChunk(map[string]any{"chunks": []any{"a", "b"}, "cursor": 1.0})
	if err != nil {
		t.Fatalf("nextChunk: %v", err)
	}
	if route != "chunk" || writes["ingest_chunk"] != "b" {
		t.Errorf("route %q chunk %v, want chunk %q: a resumed run must not restart the document", route, writes["ingest_chunk"], "b")
	}
}

// The library's declared contract has to match what the code writes, or
// engine.ValidateContracts checks a graph against a fiction.
func TestIngestBuiltinsDeclareWhatTheyWrite(t *testing.T) {
	lib := Builtins()
	for name, want := range map[string]map[string]engine.WriteKind{
		"chunk_document": {"ingest_chunks": engine.WriteAbsolute, "ingest_tier": engine.WriteAbsolute},
		"next_chunk":     {"ingest_chunk": engine.WriteAbsolute, "ingest_cursor": engine.WriteDelta},
	} {
		b, ok := lib[name]
		if !ok {
			t.Fatalf("Builtins() has no %q", name)
		}
		if len(b.Writes) != len(want) {
			t.Errorf("%s declares %v, want %v", name, b.Writes, want)
			continue
		}
		for channel, kind := range want {
			if b.Writes[channel] != kind {
				t.Errorf("%s declares %s as %v, want %v", name, channel, b.Writes[channel], kind)
			}
		}
	}
}
