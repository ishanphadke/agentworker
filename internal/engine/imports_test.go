package engine

import (
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

const modulePath = "github.com/ishanphadke/agentworker"

// leafImports are the only packages under internal/ the engine may import,
// and README.md names the same list. Each is a leaf, importing nothing
// from internal/ itself, so the engine depends on no node implementation
// and on nothing that could come to depend on it.
var leafImports = []string{
	modulePath + "/internal/sqlitestore",
	modulePath + "/internal/textlimit",
}

// internalImports lists the internal/ packages the non-test Go files in
// dir import, read from the source rather than the build so the check
// needs no toolchain and no network.
func internalImports(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("reading %s: %v", dir, err)
	}
	seen := map[string]bool{}
	fset := token.NewFileSet()
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, filepath.Join(dir, name), nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parsing %s: %v", name, err)
		}
		for _, imp := range f.Imports {
			path := strings.Trim(imp.Path.Value, `"`)
			if strings.HasPrefix(path, modulePath+"/internal/") {
				seen[path] = true
			}
		}
	}
	out := make([]string, 0, len(seen))
	for p := range seen {
		out = append(out, p)
	}
	sort.Strings(out)
	return out
}

// The engine depends on nothing in internal/ but the leaves above, and
// they depend on nothing in internal/ at all. internal/observability is
// the import this exists to stop: spans are placed by Span.At with the
// plain values Where returns, so the engine never needs the span type.
func TestEngineImportsOnlyLeafPackages(t *testing.T) {
	allowed := map[string]bool{}
	for _, p := range leafImports {
		allowed[p] = true
	}
	for _, p := range internalImports(t, ".") {
		if !allowed[p] {
			t.Errorf("internal/engine imports %s, but may import only %v (see README.md)", p, leafImports)
		}
	}
	for _, leaf := range leafImports {
		dir := filepath.Join("..", strings.TrimPrefix(leaf, modulePath+"/internal/"))
		if got := internalImports(t, dir); len(got) > 0 {
			t.Errorf("%s is meant to be a leaf, but imports %v", leaf, got)
		}
	}
}
