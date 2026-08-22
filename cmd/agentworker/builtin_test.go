package main

import (
	"bytes"
	"strings"
	"testing"

	"github.com/ishanphadke/agentworker/internal/subgraphs"
)

// ingestHostDef is the shape an author writes to use a shipped subgraph:
// one node naming the source, the six channels inlining makes them declare
// verbatim, and a mapping for everything else (see
// internal/subgraphs/ingest.yaml).
const ingestHostDef = `
version: v1
name: ingest-host
entry: ingest

state:
  contract: string
  group: string
  contract_summary: string
  clause_parts: string
  clause_lines: { type: array, reducer: append }
  ingest_text: string
  ingest_chunks: array
  ingest_tier: string
  ingest_cursor: { type: integer, reducer: add }
  ingest_chunk: string
  memory_write: object

nodes:
  ingest:
    kind: subgraph
    source: builtin:ingest
    inputs:
      ingest_document: contract
      ingest_group: group
    outputs:
      ingest_digest: contract_summary
      ingest_extraction: clause_parts
      ingest_summaries: clause_lines
    routes: [ingested]

  finish:
    kind: function
    fn: record_declined_contract
    args:
      reason: contract_summary

edges:
  ingest:
    ingested: finish
`

// A definition reaches the shipped subgraphs through the CLI's one
// loader, which is what makes "agent validate" and "agent run" agree
// about what builtin:ingest means. Two loaders would be two answers, and
// the one a user checked would not be the one that ran.
//
// The node count is the assertion that the definition really inlined: two
// nodes are written and seven run, six of them ingest's own.
func TestValidateFileResolvesAShippedSubgraph(t *testing.T) {
	dir := t.TempDir()
	path := writeFile(t, dir, "ingest-host.yaml", ingestHostDef)

	var stdout, stderr bytes.Buffer
	code := validateFile(path, &stdout, &stderr)

	if code != 0 {
		t.Fatalf("code = %d, want 0: builtin:ingest should resolve without a file on disk\nstderr:\n%s", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), "7 node(s)") {
		t.Errorf("stdout = %q, want a graph of 7 nodes: the shipped subgraph's six plus the parent's own", stdout.String())
	}
}

// A misspelled shipped source has no directory the author can go and
// list, so the refusal has to come from the resolver that knows what is
// shipped and has to name the alternatives itself.
//
// Asserting only that stderr mentions "injest" and "ingest" would not show
// that. The host node here is called "ingest", so the loader's own
// "node \"ingest\": resolving \"builtin:injest\"" prefix supplies both names
// on a build that ships no subgraphs at all. What is checked instead is
// the shipped resolver's own message and the list of names it offers after
// it.
func TestValidateFileRejectsAnUnknownShippedSubgraph(t *testing.T) {
	dir := t.TempDir()
	path := writeFile(t, dir, "typo.yaml", strings.Replace(ingestHostDef, "builtin:ingest", "builtin:injest", 1))

	var stdout, stderr bytes.Buffer
	if code := validateFile(path, &stdout, &stderr); code == 0 {
		t.Fatalf("code = 0, want a failure: %q names no shipped subgraph", "builtin:injest")
	}

	got := stderr.String()
	if !strings.Contains(got, `no subgraph named "injest"`) {
		t.Fatalf("stderr does not carry the shipped resolver's refusal, so the source fell through to the file system and the author was told a path was missing instead of what this build ships:\n%s", got)
	}
	_, offered, found := strings.Cut(got, ", only ")
	if !found {
		t.Fatalf("the refusal offers no alternatives, so the author has nothing to correct towards:\n%s", got)
	}
	shipped := subgraphs.Names()
	if len(shipped) == 0 {
		t.Fatal("this build ships no subgraphs, so there is nothing for the error to have offered")
	}
	for _, name := range shipped {
		if !strings.Contains(offered, name) {
			t.Errorf("the alternatives %q omit the shipped subgraph %q:\n%s", strings.TrimSpace(offered), name, got)
		}
	}
}
