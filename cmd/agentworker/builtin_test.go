package main

import (
	"bytes"
	"strings"
	"testing"
)

// ingestHostDef is the shape an author writes to use a shipped subgraph:
// one node naming the source, plus the channels inlining makes them
// declare (see internal/subgraphs/ingest.yaml).
const ingestHostDef = `
version: v1
name: ingest-host
entry: ingest

state:
  contract: string
  group: string
  contract_summary: string
  ingest_text: string
  ingest_chunks: array
  ingest_tier: string
  ingest_cursor: { type: integer, reducer: add }
  ingest_chunk: string
  ingest_extraction: string
  ingest_summaries: { type: array, reducer: append }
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

// A misspelled shipped source says what this build actually ships, since
// the author has no directory to go and look in.
func TestValidateFileRejectsAnUnknownShippedSubgraph(t *testing.T) {
	dir := t.TempDir()
	path := writeFile(t, dir, "typo.yaml", strings.Replace(ingestHostDef, "builtin:ingest", "builtin:injest", 1))

	var stdout, stderr bytes.Buffer
	if code := validateFile(path, &stdout, &stderr); code == 0 {
		t.Fatalf("code = 0, want a failure: %q names no shipped subgraph", "builtin:injest")
	}
	for _, want := range []string{"injest", "ingest"} {
		if !strings.Contains(stderr.String(), want) {
			t.Errorf("stderr does not mention %q, so the author cannot see what they meant:\n%s", want, stderr.String())
		}
	}
}
