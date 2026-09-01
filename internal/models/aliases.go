package models

import (
	"errors"
	"fmt"
	"sort"
)

// Aliases maps the names a definition gives a model to the models this
// machine runs. A definition says model: smart and stays portable. The
// table on each machine says what smart is there. It is the split memory
// groups and approval audiences already use: the YAML names the thing and
// local configuration resolves it. cmd/agentworker reads the table from
// the aliases section of <home>/models.yaml.
//
// A name the table does not hold is sent to the server as written, so a
// definition can name a concrete model directly, which is how a run is
// tried locally before anyone writes a table. The cost is that this
// package cannot tell an alias nobody defined from a model named on
// purpose, so it refuses neither: "agent validate" reports every name it
// will pass through, and a name no server knows fails at the server
// before any generation is paid for.
//
// One level deep: a target is always a model name, never another alias,
// and ParseAliases rejects a table that chains. Fallback chains are
// deliberately absent, and agentworker-4i2 records why: a fallback taken
// without a capability check turns a model that declines to call a tool
// into one that calls it, which is a safety regression dressed as
// resilience.
type Aliases map[string]string

// ParseAliases checks a table read from local configuration and returns it
// as Aliases. Every problem is reported at once, in name order, the way
// permissions.ParseRuleSet reports every bad rule.
func ParseAliases(table map[string]string) (Aliases, error) {
	names := make([]string, 0, len(table))
	for name := range table {
		names = append(names, name)
	}
	sort.Strings(names)

	var errs []error
	for _, name := range names {
		target := table[name]
		switch {
		case name == "":
			errs = append(errs, errors.New("an alias needs a name"))
		case target == "":
			errs = append(errs, fmt.Errorf("alias %q names no model", name))
		default:
			if _, chained := table[target]; chained {
				errs = append(errs, fmt.Errorf("alias %q names %q, which is itself an alias: name the model it stands for", name, target))
			}
		}
	}
	if len(errs) > 0 {
		return nil, errors.Join(errs...)
	}
	return Aliases(table), nil
}

// Resolve returns the model name to send for name: the table's target when
// name is an alias, and name itself when it is not. aliased says which, for
// a caller that reports rather than sends.
func (a Aliases) Resolve(name string) (model string, aliased bool) {
	if target, ok := a[name]; ok {
		return target, true
	}
	return name, false
}
