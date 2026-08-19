package functions

// Builtins returns the standard library, keyed by the name a graph's fn
// field names. A fresh map is returned on every call, so a caller adding a
// project-specific entry or overriding one for a test cannot mutate what
// another caller sees.
func Builtins() map[string]Func {
	return map[string]Func{
		"prepare_sections":     prepareSections,
		"assemble_brief":       assembleBrief,
		"split_clauses":        splitClauses,
		"compare_totals":       compareTotals,
		"check_expense_policy": checkExpensePolicy,
		"compare_answers":      compareAnswers,
		"verify_signatures":    verifySignatures,
		"changelog_has_entry":  changelogHasEntry,
		"all_checks_passed":    allChecksPassed,
		"majority_vote":        majorityVote,
		"pick_cheapest":        pickCheapest,
		"increment_attempts":   incrementAttempts,
		"record_empty_window":  recordEmptyWindow,
	}
}
