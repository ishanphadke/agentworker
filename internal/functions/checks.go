package functions

import (
	"fmt"
	"math"
	"strings"

	"github.com/ishanphadke/agentworker/internal/engine"
)

// totalsEpsilon is how close two totals have to be to count as matching.
// Exact equality would fail on ordinary floating point rounding from a
// currency sum, and anything looser than a cent stops meaning "matches".
const totalsEpsilon = 0.01

// compareTotals checks a computed total against what was claimed, the way
// expense-audit uses it: a solver produces one number, a report claims
// another, and only code should decide whether they agree.
func compareTotals(args map[string]any) (engine.Writes, string, error) {
	computed, err := argFloat(args, "computed")
	if err != nil {
		return nil, "", err
	}
	claimed, err := argFloat(args, "claimed")
	if err != nil {
		return nil, "", err
	}
	if math.Abs(computed-claimed) <= totalsEpsilon {
		return nil, "matches", nil
	}
	return nil, "mismatch", nil
}

// expensePolicyLimit is the flat per-line-item ceiling checkExpensePolicy
// enforces.
const expensePolicyLimit = 500.0

// checkExpensePolicy flags line items over the policy limit. Each item is
// an object with at least an "amount" field.
func checkExpensePolicy(args map[string]any) (engine.Writes, string, error) {
	items, err := argSlice(args, "items")
	if err != nil {
		return nil, "", err
	}

	var violations []any
	for i, item := range items {
		amount, err := fieldFloat(item, "amount")
		if err != nil {
			return nil, "", fmt.Errorf("line item %d: %w", i, err)
		}
		if amount > expensePolicyLimit {
			violations = append(violations, fmt.Sprintf(
				"line item %d: $%.2f exceeds the $%.2f policy limit", i, amount, expensePolicyLimit))
		}
	}
	if len(violations) > 0 {
		return engine.Writes{"violations": violations}, "violations_found", nil
	}
	return nil, "compliant", nil
}

// compareAnswers checks a model's proposed answers against a solver's
// computed ones, index for index. proposed items are objects with an
// "answer" field; computed items are the solver's answers as plain strings.
func compareAnswers(args map[string]any) (engine.Writes, string, error) {
	proposed, err := argSlice(args, "proposed")
	if err != nil {
		return nil, "", err
	}
	computed, err := argSlice(args, "computed")
	if err != nil {
		return nil, "", err
	}
	if len(proposed) != len(computed) {
		return nil, "", fmt.Errorf("proposed has %d problems but computed has %d solutions", len(proposed), len(computed))
	}

	var failures []any
	for i, p := range proposed {
		answer, err := fieldString(p, "answer")
		if err != nil {
			return nil, "", fmt.Errorf("problem %d: %w", i, err)
		}
		solved, ok := computed[i].(string)
		if !ok {
			return nil, "", fmt.Errorf("solution %d is %T, want a string", i, computed[i])
		}
		if strings.TrimSpace(answer) != strings.TrimSpace(solved) {
			failures = append(failures, fmt.Sprintf("problem %d: proposed %q, solver says %q", i, answer, solved))
		}
	}
	if len(failures) > 0 {
		return engine.Writes{"failures": failures}, "some_wrong", nil
	}
	return nil, "all_correct", nil
}

// verifySignatures checks that every build artifact is signed. Each file is
// an object with "name" and "signed" fields. A pass writes checks_passed so
// an add-reducer gate channel can accumulate it alongside the other checks
// a release requires.
func verifySignatures(args map[string]any) (engine.Writes, string, error) {
	files, err := argSlice(args, "files")
	if err != nil {
		return nil, "", err
	}
	if len(files) == 0 {
		return nil, "", fmt.Errorf("no artifacts to verify")
	}

	var failures []any
	for i, f := range files {
		signed, err := fieldBool(f, "signed")
		if err != nil {
			return nil, "", fmt.Errorf("artifact %d: %w", i, err)
		}
		if !signed {
			name, _ := fieldString(f, "name")
			if name == "" {
				name = fmt.Sprintf("artifact %d", i)
			}
			failures = append(failures, fmt.Sprintf("%s is unsigned", name))
		}
	}
	if len(failures) > 0 {
		return engine.Writes{"failures": failures}, "unsigned", nil
	}
	return engine.Writes{"checks_passed": 1}, "signed", nil
}

// changelogHasEntry checks that a changelog mentions the release it claims
// to cover. checks_passed accumulates the same way verifySignatures' does,
// so both can feed one gate.
func changelogHasEntry(args map[string]any) (engine.Writes, string, error) {
	changelog, err := argString(args, "changelog")
	if err != nil {
		return nil, "", err
	}
	release, err := argString(args, "release")
	if err != nil {
		return nil, "", err
	}
	if release == "" {
		return nil, "", fmt.Errorf("release is empty")
	}

	if strings.Contains(changelog, release) {
		return engine.Writes{"checks_passed": 1}, "present", nil
	}
	return engine.Writes{"failures": []any{fmt.Sprintf("changelog has no entry for %s", release)}}, "missing", nil
}

// allChecksPassed is the gate at the end of a checklist: ready once passed
// reaches required, blocked otherwise. required is an explicit argument
// rather than a constant baked into the builtin, since how many checks a
// release needs is a property of the graph, not of the library.
func allChecksPassed(args map[string]any) (engine.Writes, string, error) {
	passed, err := argInt(args, "passed")
	if err != nil {
		return nil, "", err
	}
	required, err := argInt(args, "required")
	if err != nil {
		return nil, "", err
	}
	if passed >= required {
		return nil, "ready", nil
	}
	return nil, "blocked", nil
}
