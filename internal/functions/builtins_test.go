package functions

import (
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/ishanphadke/agentworker/internal/engine"
)

// builtinCase is one call into a builtin: the args it receives and what it
// should produce or fail with. Shared across every table in this file.
type builtinCase struct {
	name    string
	args    map[string]any
	wantW   engine.Writes
	wantR   string
	wantErr bool
}

// runBuiltinCases drives a builtin through the registry rather than by
// calling the function directly, so every case also proves the name a
// graph writes still reaches this implementation, and checks each expected
// write against the contract the entry declares. The case tables already
// cover both routes of most builtins, which makes them the cheapest place
// to catch a Writes declaration drifting from the code.
func runBuiltinCases(t *testing.T, name string, cases []builtinCase) {
	t.Helper()
	b, ok := Builtins()[name]
	if !ok {
		t.Fatalf("Builtins() has no entry for %q", name)
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w, route, err := b.Call(tc.args)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("want an error, got writes=%v route=%q", w, route)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if route != tc.wantR {
				t.Errorf("route = %q, want %q", route, tc.wantR)
			}
			if !reflect.DeepEqual(w, tc.wantW) {
				t.Errorf("writes = %#v, want %#v", w, tc.wantW)
			}
			for channel := range tc.wantW {
				if _, declared := b.Writes[channel]; !declared {
					t.Errorf("wrote channel %q, which %q does not declare in Writes", channel, name)
				}
			}
		})
	}
}

func TestPrepareSections(t *testing.T) {
	runBuiltinCases(t, "prepare_sections", []builtinCase{
		{
			name:  "splits on blank lines",
			args:  map[string]any{"text": "Intro paragraph.\n\nSecond section.\n\nThird section."},
			wantW: engine.Writes{"parts": []any{"Intro paragraph.", "Second section.", "Third section."}},
			wantR: "ready",
		},
		{
			name:  "single section with no blank line",
			args:  map[string]any{"text": "Just one block of text."},
			wantW: engine.Writes{"parts": []any{"Just one block of text."}},
			wantR: "ready",
		},
		// A document written on Windows or lifted out of a PDF separates
		// its paragraphs with \r\n\r\n. Splitting on \n\n alone does not
		// see that boundary, so the whole document arrives as one section
		// and every downstream step works on a blob (agentworker-6us).
		{
			name:  "splits a CRLF document on its paragraph boundaries",
			args:  map[string]any{"text": "Intro paragraph.\r\n\r\nSecond section.\r\n\r\nThird section."},
			wantW: engine.Writes{"parts": []any{"Intro paragraph.", "Second section.", "Third section."}},
			wantR: "ready",
		},
		// One document can carry both endings: a CRLF file edited on a Unix
		// machine, or two sources concatenated. Each boundary counts on its
		// own terms rather than the file having to pick one convention.
		{
			name:  "splits a document mixing CRLF and LF boundaries",
			args:  map[string]any{"text": "First.\r\n\r\nSecond.\n\nThird.\r\n\nFourth."},
			wantW: engine.Writes{"parts": []any{"First.", "Second.", "Third.", "Fourth."}},
			wantR: "ready",
		},
		// A single CRLF line break is not a paragraph boundary, so a
		// wrapped paragraph stays one section and its carriage returns do
		// not ride into the text.
		{
			name:  "keeps a CRLF-wrapped paragraph whole and free of carriage returns",
			args:  map[string]any{"text": "One clause,\r\nwrapped across lines."},
			wantW: engine.Writes{"parts": []any{"One clause,\nwrapped across lines."}},
			wantR: "ready",
		},
		// A trailing boundary ends the last section rather than opening an
		// empty one.
		{
			name:  "a trailing CRLF break adds no empty section",
			args:  map[string]any{"text": "First.\r\n\r\nSecond.\r\n\r\n"},
			wantW: engine.Writes{"parts": []any{"First.", "Second."}},
			wantR: "ready",
		},
		{name: "empty text errors", args: map[string]any{"text": "   \n\n  "}, wantErr: true},
		{name: "missing arg errors", args: map[string]any{}, wantErr: true},
		{name: "wrong type errors", args: map[string]any{"text": 5}, wantErr: true},
	})
}

func TestAssembleBrief(t *testing.T) {
	runBuiltinCases(t, "assemble_brief", []builtinCase{
		{
			name:  "joins parts with a blank line",
			args:  map[string]any{"parts": []any{"first", "second"}},
			wantW: engine.Writes{"brief": "first\n\nsecond"},
			wantR: "",
		},
		{
			name:  "single part",
			args:  map[string]any{"parts": []any{"only"}},
			wantW: engine.Writes{"brief": "only"},
			wantR: "",
		},
		{
			name:  "empty list joins to an empty brief",
			args:  map[string]any{"parts": []any{}},
			wantW: engine.Writes{"brief": ""},
			wantR: "",
		},
		{name: "non-string element errors", args: map[string]any{"parts": []any{1}}, wantErr: true},
	})
}

func TestSplitClauses(t *testing.T) {
	runBuiltinCases(t, "split_clauses", []builtinCase{
		{
			name:  "one clause per line",
			args:  map[string]any{"text": "1. Term one.\n2. Term two.\n\n3. Term three."},
			wantW: engine.Writes{"clauses": []any{"1. Term one.", "2. Term two.", "3. Term three."}},
			wantR: "split",
		},
		{
			name:  "falls back to sentence splitting for one unbroken paragraph",
			args:  map[string]any{"text": "First clause. Second clause. Third clause."},
			wantW: engine.Writes{"clauses": []any{"First clause", "Second clause", "Third clause"}},
			wantR: "split",
		},
		{name: "empty text errors", args: map[string]any{"text": ""}, wantErr: true},
	})
}

func TestCompareTotals(t *testing.T) {
	runBuiltinCases(t, "compare_totals", []builtinCase{
		{name: "exact match", args: map[string]any{"computed": 100.0, "claimed": 100.0}, wantR: "matches"},
		{name: "within epsilon", args: map[string]any{"computed": 100.0, "claimed": 100.005}, wantR: "matches"},
		{name: "mismatch", args: map[string]any{"computed": 100.0, "claimed": 150.0}, wantR: "mismatch"},
		{name: "accepts int-typed args", args: map[string]any{"computed": 100, "claimed": 100}, wantR: "matches"},
		{name: "missing arg errors", args: map[string]any{"computed": 100.0}, wantErr: true},
	})
}

func TestCheckExpensePolicy(t *testing.T) {
	runBuiltinCases(t, "check_expense_policy", []builtinCase{
		{
			name:  "all within limit",
			args:  map[string]any{"items": []any{map[string]any{"amount": 50.0}, map[string]any{"amount": 200.0}}},
			wantR: "compliant",
		},
		{
			name: "one over limit",
			args: map[string]any{"items": []any{map[string]any{"amount": 600.0}}},
			wantW: engine.Writes{"violations": []any{
				"line item 0: $600.00 exceeds the $500.00 policy limit",
			}},
			wantR: "violations_found",
		},
		{name: "item missing amount errors", args: map[string]any{"items": []any{map[string]any{}}}, wantErr: true},
	})
}

func TestCompareAnswers(t *testing.T) {
	runBuiltinCases(t, "compare_answers", []builtinCase{
		{
			name: "all correct",
			args: map[string]any{
				"proposed": []any{map[string]any{"answer": "4"}, map[string]any{"answer": "9"}},
				"computed": []any{"4", "9"},
			},
			wantR: "all_correct",
		},
		{
			name: "one wrong",
			args: map[string]any{
				"proposed": []any{map[string]any{"answer": "5"}},
				"computed": []any{"4"},
			},
			wantW: engine.Writes{"failures": []any{`problem 0: proposed "5", solver says "4"`}},
			wantR: "some_wrong",
		},
		{
			name: "length mismatch errors",
			args: map[string]any{
				"proposed": []any{map[string]any{"answer": "4"}},
				"computed": []any{},
			},
			wantErr: true,
		},
	})
}

func TestVerifySignatures(t *testing.T) {
	runBuiltinCases(t, "verify_signatures", []builtinCase{
		{
			name: "all signed",
			args: map[string]any{"files": []any{
				map[string]any{"name": "a.tar.gz", "signed": true},
				map[string]any{"name": "b.tar.gz", "signed": true},
			}},
			wantW: engine.Writes{"checks_passed": 1},
			wantR: "signed",
		},
		{
			name: "one unsigned",
			args: map[string]any{"files": []any{
				map[string]any{"name": "a.tar.gz", "signed": true},
				map[string]any{"name": "b.tar.gz", "signed": false},
			}},
			wantW: engine.Writes{"failures": []any{"b.tar.gz is unsigned"}},
			wantR: "unsigned",
		},
		{name: "no files errors", args: map[string]any{"files": []any{}}, wantErr: true},
	})
}

func TestChangelogHasEntry(t *testing.T) {
	runBuiltinCases(t, "changelog_has_entry", []builtinCase{
		{
			name:  "entry present",
			args:  map[string]any{"changelog": "## v1.2.0\n- fixed bugs\n\n## v1.1.0\n- initial", "release": "v1.2.0"},
			wantW: engine.Writes{"checks_passed": 1},
			wantR: "present",
		},
		{
			name:  "entry missing",
			args:  map[string]any{"changelog": "## v1.1.0\n- initial", "release": "v1.2.0"},
			wantW: engine.Writes{"failures": []any{"changelog has no entry for v1.2.0"}},
			wantR: "missing",
		},
	})
}

func TestAllChecksPassed(t *testing.T) {
	runBuiltinCases(t, "all_checks_passed", []builtinCase{
		{name: "passed equals required", args: map[string]any{"passed": 3, "required": 3}, wantR: "ready"},
		{name: "passed exceeds required", args: map[string]any{"passed": 4, "required": 3}, wantR: "ready"},
		{name: "passed short of required", args: map[string]any{"passed": 2, "required": 3}, wantR: "blocked"},
		{name: "float-typed args from a resumed checkpoint", args: map[string]any{"passed": 3.0, "required": 3.0}, wantR: "ready"},
	})
}

func TestMajorityVote(t *testing.T) {
	runBuiltinCases(t, "majority_vote", []builtinCase{
		{
			name:  "clear majority",
			args:  map[string]any{"ballots": []any{"billing", "billing", "onboarding"}},
			wantW: engine.Writes{"label": "billing"},
			wantR: "agreed",
		},
		{
			name:  "unanimous",
			args:  map[string]any{"ballots": []any{"billing", "billing", "billing"}},
			wantW: engine.Writes{"label": "billing"},
			wantR: "agreed",
		},
		{
			name:  "tie splits",
			args:  map[string]any{"ballots": []any{"billing", "onboarding"}},
			wantR: "split",
		},
		{name: "no ballots errors", args: map[string]any{"ballots": []any{}}, wantErr: true},
	})
}

func TestPickCheapest(t *testing.T) {
	runBuiltinCases(t, "pick_cheapest", []builtinCase{
		{
			name: "middle quote is cheapest",
			args: map[string]any{"quotes": []any{
				map[string]any{"vendor": "acme", "price": 42.0},
				map[string]any{"vendor": "globex", "price": 30.0},
				map[string]any{"vendor": "initech", "price": 55.0},
			}},
			wantW: engine.Writes{"vendor": "globex", "price": 30.0},
			wantR: "chosen",
		},
		{name: "no quotes errors", args: map[string]any{"quotes": []any{}}, wantErr: true},
	})
}

func TestIncrementAttempts(t *testing.T) {
	runBuiltinCases(t, "increment_attempts", []builtinCase{
		{
			name:  "under the limit retries",
			args:  map[string]any{"attempts": 0, "limit": 3},
			wantW: engine.Writes{"attempts": 1},
			wantR: "retry",
		},
		{
			name:  "reaching the limit gives up",
			args:  map[string]any{"attempts": 2, "limit": 3},
			wantW: engine.Writes{"attempts": 1},
			wantR: "give_up",
		},
	})
}

func TestRecordEmptyWindow(t *testing.T) {
	w, route, err := Builtins()["record_empty_window"].Call(nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if route != "" {
		t.Errorf("route = %q, want empty", route)
	}
	if w["digest"] == "" {
		t.Errorf("want a non-empty digest note")
	}
}

func TestBuiltinsRegistersEveryFunctionByItsOwnName(t *testing.T) {
	// A stale key would silently disable a builtin without breaking the
	// build, since Func values are unexported and Go cannot compare them
	// for equality against a table. Calling each one is the only check
	// that actually confirms name and implementation still match.
	reg := Builtins()
	names := []string{
		"prepare_sections", "assemble_brief", "split_clauses",
		"compare_totals", "check_expense_policy", "compare_answers",
		"verify_signatures", "changelog_has_entry", "all_checks_passed",
		"majority_vote", "pick_cheapest", "increment_attempts",
		"record_empty_window", "chunk_document", "next_chunk",
	}
	if len(reg) != len(names) {
		t.Errorf("Builtins() has %d entries, want %d", len(reg), len(names))
	}
	for _, n := range names {
		if _, ok := reg[n]; !ok {
			t.Errorf("Builtins() is missing %q", n)
		}
	}
}

// contractProbes is one complete, valid call into every builtin, keyed by
// the name it is registered under. It exists so the Args a builtin
// declares can be checked against the args its code actually reads, which
// is the drift a contract kept beside an implementation is always one edit
// away from.
var contractProbes = map[string]map[string]any{
	"prepare_sections":     {"text": "First section.\n\nSecond section."},
	"assemble_brief":       {"parts": []any{"first", "second"}},
	"split_clauses":        {"text": "1. Term one.\n2. Term two."},
	"compare_totals":       {"computed": 100.0, "claimed": 100.0},
	"check_expense_policy": {"items": []any{map[string]any{"amount": 50.0}}},
	"compare_answers": {
		"proposed": []any{map[string]any{"answer": "4"}},
		"computed": []any{"4"},
	},
	"verify_signatures":   {"files": []any{map[string]any{"name": "a.tar.gz", "signed": true}}},
	"changelog_has_entry": {"changelog": "## v1.2.0", "release": "v1.2.0"},
	"all_checks_passed":   {"passed": 3, "required": 3},
	"majority_vote":       {"ballots": []any{"billing", "billing"}},
	"pick_cheapest":       {"quotes": []any{map[string]any{"vendor": "acme", "price": 42.0}}},
	"increment_attempts":  {"attempts": 0, "limit": 3},
	"record_empty_window": {},
	"chunk_document":      {"text": "A clause.\n\nAnother clause."},
	"next_chunk":          {"chunks": []any{"a"}, "cursor": 0},
}

// TestBuiltinArgsMatchWhatTheCodeReads is the drift guard on the Args half
// of every contract, and it catches both directions.
//
// Calling a builtin with exactly its declared args must not fail for a
// missing one, which is what fails if the code reads an argument the entry
// forgot to declare. Dropping any one declared arg must then fail naming
// it, which is what fails if the entry declares an argument the code never
// reads. Between them a graph author is told the truth about what a node
// has to map.
func TestBuiltinArgsMatchWhatTheCodeReads(t *testing.T) {
	lib := Builtins()
	if len(contractProbes) != len(lib) {
		t.Fatalf("%d probes for %d builtins, so one was added without a probe to check its args", len(contractProbes), len(lib))
	}

	for name, b := range lib {
		probe, ok := contractProbes[name]
		if !ok {
			t.Errorf("no probe for %q", name)
			continue
		}
		t.Run(name, func(t *testing.T) {
			declared := map[string]bool{}
			for _, a := range b.Args {
				declared[a] = true
			}
			if len(declared) != len(probe) {
				t.Fatalf("probe supplies %v but Args declares %v", sortedProbeKeys(probe), b.Args)
			}
			for a := range probe {
				if !declared[a] {
					t.Fatalf("probe supplies %q, which Args does not declare", a)
				}
			}

			if _, _, err := b.Call(probe); err != nil && strings.Contains(err.Error(), "missing arg") {
				t.Errorf("calling with every declared arg still reports %v, so Args omits one the code reads", err)
			}

			for _, a := range b.Args {
				reduced := map[string]any{}
				for k, v := range probe {
					if k != a {
						reduced[k] = v
					}
				}
				_, _, err := b.Call(reduced)
				if err == nil || !strings.Contains(err.Error(), a) {
					t.Errorf("dropping arg %q gave %v, want an error naming it: Args declares an argument the code never reads", a, err)
				}
			}
		})
	}
}

func sortedProbeKeys(m map[string]any) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
