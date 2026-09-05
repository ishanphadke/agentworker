package subgraphs_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/subgraphs"
)

// Every shipped definition has to parse, or it is a broken file nobody
// finds until an author names it. Names is what the resolver's own error
// message offers as the alternatives, so it has to agree.
func TestEveryShippedDefinitionParses(t *testing.T) {
	names := subgraphs.Names()
	if len(names) == 0 {
		t.Fatal("this build ships no subgraphs, so the embed pattern matched nothing")
	}
	for _, name := range names {
		g, err := subgraphs.Resolver{}.Resolve(subgraphs.Prefix + name)
		if err != nil {
			t.Errorf("resolving %q: %v", name, err)
			continue
		}
		if g.Name == "" || g.Entry == "" {
			t.Errorf("%q parsed to a graph with name %q and entry %q", name, g.Name, g.Entry)
		}
	}
}

// The Resolver contract: parse, do not validate. A chainable subgraph
// declares an exit route its parent wires, so it does not stand alone,
// and a resolver built on engine.Load would refuse every one of them.
func TestShippedDefinitionsAreParsedNotValidated(t *testing.T) {
	g, err := subgraphs.Resolver{}.Resolve("builtin:ingest")
	if err != nil {
		t.Fatalf("resolving ingest: %v", err)
	}
	if err := engine.Validate(g); err == nil {
		t.Fatal("ingest validates on its own, so this test no longer proves the resolver stops short of validation")
	}
}

// Everything that is not a shipped source keeps meaning what it meant, so
// layering the shipped definitions over the file system costs an existing
// definition nothing.
func TestUnknownPrefixFallsThroughToNext(t *testing.T) {
	var asked string
	r := subgraphs.Resolver{Next: engine.ResolverFunc(func(source string) (*engine.Graph, error) {
		asked = source
		return &engine.Graph{Name: "from disk"}, nil
	})}

	g, err := r.Resolve("sub/child.yaml")
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if asked != "sub/child.yaml" {
		t.Errorf("the next resolver was asked for %q, want the source unchanged", asked)
	}
	if g.Name != "from disk" {
		t.Errorf("got graph %q, want the one the next resolver returned", g.Name)
	}
}

// A source the next resolver rejects fails with its error, not with one
// this layer invented, so a missing file still reads as a missing file.
func TestNextResolverErrorSurvives(t *testing.T) {
	want := errors.New("open sub/child.yaml: no such file or directory")
	r := subgraphs.Resolver{Next: engine.ResolverFunc(func(string) (*engine.Graph, error) { return nil, want })}

	if _, err := r.Resolve("sub/child.yaml"); !errors.Is(err, want) {
		t.Errorf("Resolve returned %v, want the next resolver's own error", err)
	}
}

// A misspelled shipped name has no directory the author can go and list,
// so the error has to carry the alternatives itself.
func TestUnknownShippedNameNamesWhatIsShipped(t *testing.T) {
	_, err := subgraphs.Resolver{}.Resolve("builtin:injest")
	if err == nil {
		t.Fatal("resolving builtin:injest succeeded, want an error")
	}
	wants := append([]string{"injest"}, subgraphs.Names()...)
	for _, want := range wants {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not mention %q", err, want)
		}
	}
}

// A shipped name cannot be talked into reading something else off disk,
// whatever the author writes after the prefix.
func TestShippedNamesCannotEscapeTheEmbeddedSet(t *testing.T) {
	for _, source := range []string{"builtin:../ingest", "builtin:/etc/passwd", "builtin:sub/ingest"} {
		if _, err := (subgraphs.Resolver{}).Resolve(source); err == nil {
			t.Errorf("Resolve(%q) succeeded, want an error", source)
		}
	}
}
