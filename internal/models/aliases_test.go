package models

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ishanphadke/agentworker/internal/engine"
)

func TestParseAliasesRejectsATableItCannotResolveThrough(t *testing.T) {
	tests := []struct {
		name  string
		table map[string]string
		want  []string
	}{
		{
			name:  "empty name",
			table: map[string]string{"": "llama3.2:3b"},
			want:  []string{"needs a name"},
		},
		{
			name:  "empty target",
			table: map[string]string{"smart": ""},
			want:  []string{`"smart"`, "names no model"},
		},
		{
			name:  "alias naming an alias",
			table: map[string]string{"smart": "fast", "fast": "llama3.2:3b"},
			want:  []string{`"smart"`, `"fast"`, "itself an alias"},
		},
		{
			name:  "alias naming itself",
			table: map[string]string{"smart": "smart"},
			want:  []string{"itself an alias"},
		},
		{
			name:  "every problem at once",
			table: map[string]string{"fast": "", "smart": ""},
			want:  []string{`"fast"`, `"smart"`},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := ParseAliases(tt.table)
			if err == nil {
				t.Fatal("ParseAliases accepted the table")
			}
			for _, want := range tt.want {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("err = %v, want it to mention %s", err, want)
				}
			}
		})
	}
}

func TestParseAliasesAcceptsATableAndAnEmptyOne(t *testing.T) {
	a, err := ParseAliases(map[string]string{"smart": "gemma3:12b", "fast": "llama3.2:3b"})
	if err != nil {
		t.Fatalf("ParseAliases: %v", err)
	}
	if got, _ := a.Resolve("smart"); got != "gemma3:12b" {
		t.Errorf("Resolve(smart) = %q, want gemma3:12b", got)
	}
	if _, err := ParseAliases(nil); err != nil {
		t.Errorf("ParseAliases(nil) = %v, want an empty table to be fine: an unconfigured machine is the ordinary state", err)
	}
}

// An alias resolves to its target, anything else passes through as
// written, and a nil table behaves like an empty one so a Runner built
// without aliases keeps sending names literally.
func TestResolveAliasesAndPassesThroughTheRest(t *testing.T) {
	a := Aliases{"smart": "gemma3:12b"}

	if got, aliased := a.Resolve("smart"); got != "gemma3:12b" || !aliased {
		t.Errorf("Resolve(smart) = %q, %v, want gemma3:12b, true", got, aliased)
	}
	if got, aliased := a.Resolve("llama3.2:3b"); got != "llama3.2:3b" || aliased {
		t.Errorf("Resolve(llama3.2:3b) = %q, %v, want it passed through unaliased", got, aliased)
	}
	if got, aliased := Aliases(nil).Resolve("smart"); got != "smart" || aliased {
		t.Errorf("nil table Resolve(smart) = %q, %v, want smart, false", got, aliased)
	}
}

// The wire is where the alias has to be gone: runner.go once sent
// n.Model.Model literally, so "smart" reached the server as a model
// called smart, which no server has.
func TestRunSendsTheAliasTargetToTheServer(t *testing.T) {
	srv, fs := newFakeServer(t, `{"risk_level":"low","risks":[]}`)
	r := &Runner{BaseURL: srv.URL, Aliases: Aliases{"smart": "gemma3:12b"}}

	if _, err := r.Run(context.Background(), assessNode(), nil); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if fs.lastBody.Model != "gemma3:12b" {
		t.Errorf("request model = %q, want gemma3:12b, the alias's target", fs.lastBody.Model)
	}
}

// A concrete name keeps working with a table that does not mention it,
// which is how a definition is tried against whatever is installed before
// a table exists, and how the existing tests send "smart" with no table.
func TestRunSendsAnUnaliasedNameAsWritten(t *testing.T) {
	srv, fs := newFakeServer(t, `{"risk_level":"low","risks":[]}`)
	r := &Runner{BaseURL: srv.URL, Aliases: Aliases{"smart": "gemma3:12b"}}

	n := assessNode()
	n.Model.Model = "llama3.2:3b"

	if _, err := r.Run(context.Background(), n, nil); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if fs.lastBody.Model != "llama3.2:3b" {
		t.Errorf("request model = %q, want llama3.2:3b sent as written", fs.lastBody.Model)
	}
}

// The embed alias joins the same table rather than staying mapped by each
// caller, and the identity the memory layer stores follows the concrete
// model: an alias can be repointed, the vectors it produced cannot.
func TestEmbedSendsTheAliasTargetAndReportsIt(t *testing.T) {
	srv, es := newEmbedServer(t, "", map[string][]float32{"x": {1, 2}})
	e := &Embedder{BaseURL: srv.URL, Aliases: Aliases{"embed": "nomic-embed-text"}}

	res, err := e.Embed(context.Background(), "embed", "x")
	if err != nil {
		t.Fatalf("Embed: %v", err)
	}
	if es.lastModel != "nomic-embed-text" {
		t.Errorf("request model = %q, want nomic-embed-text, the alias's target", es.lastModel)
	}
	if res.Model != "nomic-embed-text" {
		t.Errorf("EmbedResult.Model = %q, want the concrete model when the server reports none", res.Model)
	}
}

// The shipped samples say model: smart and model: fast throughout, and
// agentworker-4i2's acceptance is that they run without those fields
// being edited. This walks every sample, puts each model node through a
// Runner holding a table such a machine would have, and checks that what
// reaches the server is the table's target and never the alias. Agent
// nodes have no runner yet, so theirs are checked against the table
// directly: the same names, the same table, once a runner exists. A model
// node Run refuses before sending is checked the same way, and the refusal
// is logged so it stays visible. No shipped sample refuses today, since
// Validate now rejects a model node whose routes and schema enum disagree
// (agentworker-8mh) and that was the one thing making one refuse. The path
// is kept because a refusal for some other reason must still not be read
// as an alias failure.
func TestShippedSamplesResolveTheirAliasesThroughATable(t *testing.T) {
	root, err := filepath.Abs("../engine/testdata/workflows")
	if err != nil {
		t.Fatalf("resolving the sample root: %v", err)
	}
	paths, err := filepath.Glob(filepath.Join(root, "valid", "*.yaml"))
	if err != nil || len(paths) == 0 {
		t.Fatalf("globbing the samples: %v (%d found)", err, len(paths))
	}
	resolver := engine.ResolverFunc(func(source string) (*engine.Graph, error) {
		data, err := os.ReadFile(filepath.Join(root, source))
		if err != nil {
			return nil, err
		}
		return engine.Parse(data)
	})

	table := Aliases{"smart": "gemma3:12b", "fast": "llama3.2:3b"}
	targets := map[string]bool{"gemma3:12b": true, "llama3.2:3b": true}

	var modelNodes, agentNodes int
	for _, path := range paths {
		t.Run(filepath.Base(path), func(t *testing.T) {
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("reading: %v", err)
			}
			g, err := engine.Load(data, resolver)
			if err != nil {
				t.Fatalf("Load: %v", err)
			}

			for i := range g.Nodes {
				n := &g.Nodes[i]
				switch {
				case n.Model != nil:
					modelNodes++
					// Any content will do: the assertion is on the
					// request, which is captured before the response is
					// read, and NewState gives every declared channel a
					// value for the node's inputs to find.
					srv, fs := newFakeServer(t, `{}`)
					r := &Runner{BaseURL: srv.URL, Aliases: table}
					_, err := r.Run(context.Background(), n, engine.NewState(g.Channels))
					if fs.calls == 0 {
						t.Logf("node %q refused before sending (%v), so its alias is checked against the table alone", n.ID, err)
						if got, aliased := table.Resolve(n.Model.Model); !aliased || !targets[got] {
							t.Errorf("node %q names model %q, which the table does not resolve", n.ID, n.Model.Model)
						}
						continue
					}
					if !targets[fs.lastBody.Model] {
						t.Errorf("node %q sent model %q, want the table's target for %q", n.ID, fs.lastBody.Model, n.Model.Model)
					}
				case n.Agent != nil:
					agentNodes++
					if got, aliased := table.Resolve(n.Agent.Model); !aliased || !targets[got] {
						t.Errorf("agent node %q names model %q, which the table does not resolve", n.ID, n.Agent.Model)
					}
				}
			}
		})
	}
	if modelNodes == 0 || agentNodes == 0 {
		t.Fatalf("walked %d model and %d agent nodes, want both kinds represented or this proves little", modelNodes, agentNodes)
	}
}
