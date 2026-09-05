package functions

import "github.com/ishanphadke/agentworker/internal/engine"

// Builtins returns the standard library, keyed by the name a graph's fn
// field names. A fresh map is returned on every call, so a caller adding a
// project-specific entry or overriding one for a test cannot mutate what
// another caller sees.
//
// Each entry carries its contract next to the implementation it registers,
// which makes the whole library's reads and writes readable in one place
// and leaves nowhere to register a builtin without saying what it does.
// The tests drive these entries rather than the bare functions, so a
// contract that drifts from the code it describes fails there.
func Builtins() map[string]Builtin {
	return map[string]Builtin{
		"prepare_sections": {
			Args:   []string{"text"},
			Writes: map[string]engine.WriteKind{"parts": engine.WriteAbsolute},
			Call:   prepareSections,
		},
		"assemble_brief": {
			Args:   []string{"parts"},
			Writes: map[string]engine.WriteKind{"brief": engine.WriteAbsolute},
			Call:   assembleBrief,
		},
		"split_clauses": {
			Args:   []string{"text"},
			Writes: map[string]engine.WriteKind{"clauses": engine.WriteAbsolute},
			Call:   splitClauses,
		},
		"compare_totals": {
			Args: []string{"computed", "claimed"},
			Call: compareTotals,
		},
		"check_expense_policy": {
			Args:   []string{"items"},
			Writes: map[string]engine.WriteKind{"violations": engine.WriteAbsolute},
			Call:   checkExpensePolicy,
		},
		"compare_answers": {
			Args:   []string{"proposed", "computed"},
			Writes: map[string]engine.WriteKind{"failures": engine.WriteAbsolute},
			Call:   compareAnswers,
		},
		"verify_signatures": {
			Args: []string{"files"},
			Writes: map[string]engine.WriteKind{
				"failures":      engine.WriteAbsolute,
				"checks_passed": engine.WriteDelta,
			},
			Call: verifySignatures,
		},
		"changelog_has_entry": {
			Args: []string{"changelog", "release"},
			Writes: map[string]engine.WriteKind{
				"failures":      engine.WriteAbsolute,
				"checks_passed": engine.WriteDelta,
			},
			Call: changelogHasEntry,
		},
		"all_checks_passed": {
			Args: []string{"passed", "required"},
			Call: allChecksPassed,
		},
		"majority_vote": {
			Args:   []string{"ballots"},
			Writes: map[string]engine.WriteKind{"label": engine.WriteAbsolute},
			Call:   majorityVote,
		},
		"pick_cheapest": {
			Args: []string{"quotes"},
			Writes: map[string]engine.WriteKind{
				"vendor": engine.WriteAbsolute,
				"price":  engine.WriteAbsolute,
			},
			Call: pickCheapest,
		},
		"increment_attempts": {
			Args:   []string{"attempts", "limit"},
			Writes: map[string]engine.WriteKind{"attempts": engine.WriteDelta},
			Call:   incrementAttempts,
		},
		"record_empty_window": {
			Writes: map[string]engine.WriteKind{"digest": engine.WriteAbsolute},
			Call:   recordEmptyWindow,
		},
		"chunk_document": {
			Args: []string{"text"},
			Writes: map[string]engine.WriteKind{
				"ingest_chunks": engine.WriteAbsolute,
				"ingest_tier":   engine.WriteAbsolute,
			},
			Call: chunkDocument,
		},
		"next_chunk": {
			Args: []string{"chunks", "cursor"},
			Writes: map[string]engine.WriteKind{
				"ingest_chunk":  engine.WriteAbsolute,
				"ingest_cursor": engine.WriteDelta,
			},
			Call: nextChunk,
		},
	}
}
