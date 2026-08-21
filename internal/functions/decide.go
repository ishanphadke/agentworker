package functions

import (
	"fmt"

	"github.com/ishanphadke/agentworker/internal/engine"
)

// majorityVote tallies string ballots (a model's samples, one theme label
// per sample) and picks the winner. A tie routes to split rather than
// picking arbitrarily among the leaders, since the point of sampling
// several times is that no single answer is trusted on its own.
func majorityVote(args map[string]any) (engine.Writes, string, error) {
	ballots, err := argStringSlice(args, "ballots")
	if err != nil {
		return nil, "", err
	}
	if len(ballots) == 0 {
		return nil, "", fmt.Errorf("no ballots to tally")
	}

	counts := map[string]int{}
	for _, b := range ballots {
		counts[b]++
	}

	var winners []string
	best := 0
	for label, n := range counts {
		switch {
		case n > best:
			best = n
			winners = []string{label}
		case n == best:
			winners = append(winners, label)
		}
	}
	if len(winners) != 1 {
		return nil, "split", nil
	}
	return engine.Writes{"label": winners[0]}, "agreed", nil
}

// pickCheapest finds the lowest-priced quote. Each quote is an object with
// "vendor" and "price" fields.
func pickCheapest(args map[string]any) (engine.Writes, string, error) {
	quotes, err := argSlice(args, "quotes")
	if err != nil {
		return nil, "", err
	}
	if len(quotes) == 0 {
		return nil, "", fmt.Errorf("no quotes to compare")
	}

	var bestVendor string
	var bestPrice float64
	for i, q := range quotes {
		vendor, err := fieldString(q, "vendor")
		if err != nil {
			return nil, "", fmt.Errorf("quote %d: %w", i, err)
		}
		price, err := fieldFloat(q, "price")
		if err != nil {
			return nil, "", fmt.Errorf("quote %d: %w", i, err)
		}
		if i == 0 || price < bestPrice {
			bestVendor, bestPrice = vendor, price
		}
	}
	return engine.Writes{"vendor": bestVendor, "price": bestPrice}, "chosen", nil
}

// incrementAttempts advances a run-scoped attempt counter and decides
// whether there is room for another try. attempts and limit are both
// explicit arguments: the builtin has no way to see how many times its own
// node has run, since a function reads only the channels it is given.
//
// The write is a delta, so the counter channel has to use the add reducer.
// Under replace it would pin at 1 and the loop would only ever end at
// engine.DefaultMaxSteps. Builtins() declares that, and
// engine.ValidateContracts is what catches the pairing.
func incrementAttempts(args map[string]any) (engine.Writes, string, error) {
	attempts, err := argInt(args, "attempts")
	if err != nil {
		return nil, "", err
	}
	limit, err := argInt(args, "limit")
	if err != nil {
		return nil, "", err
	}

	route := "retry"
	if attempts+1 >= limit {
		route = "give_up"
	}
	return engine.Writes{"attempts": 1}, route, nil
}
