package tools

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// documentRoot lays out the tree every case below reads against:
//
//	<root>/contract.md            the document
//	<root>/notes/plain.txt        a second one, a directory down
//	<root>/secrets/private.md     what a link is aimed at
//	<root>/reports/              an empty directory
//	<outside>/stolen.md           what a root cannot reach
//
// It returns the root and its sibling, which is deliberately not under
// it.
func documentRoot(t *testing.T) (root, outside string) {
	t.Helper()
	base := t.TempDir()
	root = filepath.Join(base, "workspace")
	outside = filepath.Join(base, "elsewhere")

	for _, dir := range []string{
		root,
		filepath.Join(root, "notes"),
		filepath.Join(root, "secrets"),
		filepath.Join(root, "reports"),
		outside,
	} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("MkdirAll %s: %v", dir, err)
		}
	}
	writeDoc(t, filepath.Join(root, "contract.md"), "# Lease\n\nThe tenant pays on the first.\n")
	writeDoc(t, filepath.Join(root, "notes/plain.txt"), "a plain note\n")
	writeDoc(t, filepath.Join(root, "secrets/private.md"), "the private one\n")
	writeDoc(t, filepath.Join(outside, "stolen.md"), "not yours\n")
	return root, outside
}

func writeDoc(t *testing.T, path, body string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("writing %s: %v", path, err)
	}
}

// extract calls the tool the way ToolRunner does, returning the text it
// wrote to the ingest channel.
func extract(t *testing.T, root, path string) (string, error) {
	t.Helper()
	tool := DocumentExtractTool(root)
	writes, err := tool.Handler(context.Background(), map[string]any{"document": path})
	if err != nil {
		if writes != nil {
			t.Errorf("a failing call returned writes %v, want none: a refused read must write nothing", writes)
		}
		return "", err
	}
	text, ok := writes[channelDocumentText].(string)
	if !ok {
		t.Fatalf("the call wrote %v, want a string on %q", writes, channelDocumentText)
	}
	return text, nil
}

// The tool the registry will take, since a tool with no Surface is
// rejected there and this one's whole reason to exist is its surface.
func TestDocumentExtractRegisters(t *testing.T) {
	reg := NewRegistry()
	if err := reg.Register(DocumentExtractTool(t.TempDir())); err != nil {
		t.Fatalf("Register: %v", err)
	}
	if _, ok := reg.Get("document_extract"); !ok {
		t.Error("the registry does not hold document_extract under its own name")
	}
}

func TestDocumentExtractReadsTextAndMarkdown(t *testing.T) {
	root, _ := documentRoot(t)

	for _, tc := range []struct {
		path string
		want string
	}{
		{"contract.md", "The tenant pays on the first."},
		{"notes/plain.txt", "a plain note"},
		{"./contract.md", "The tenant pays on the first."},
		{filepath.Join(root, "contract.md"), "The tenant pays on the first."},
		// Cleaning happens before containment, so a path that steps out
		// and back in is the file it names, not an escape.
		{"notes/../contract.md", "The tenant pays on the first."},
	} {
		text, err := extract(t, root, tc.path)
		if err != nil {
			t.Errorf("extract(%q): %v", tc.path, err)
			continue
		}
		if !strings.Contains(text, tc.want) {
			t.Errorf("extract(%q) = %q, want text containing %q", tc.path, text, tc.want)
		}
	}
}

// Line endings survive the read untouched. chunk_document is what gives
// a blank line meaning, so normalizing here would put that rule in two
// packages and hide which one a document actually went through.
func TestDocumentExtractLeavesLineEndingsAlone(t *testing.T) {
	root, _ := documentRoot(t)
	writeDoc(t, filepath.Join(root, "crlf.txt"), "first\r\n\r\nsecond\r\n")

	text, err := extract(t, root, "crlf.txt")
	if err != nil {
		t.Fatalf("extract: %v", err)
	}
	if text != "first\r\n\r\nsecond\r\n" {
		t.Errorf("extract = %q, want the file's bytes verbatim", text)
	}
}

// Both spellings of one file have to produce one surface, or a rule
// gating the relative form silently misses the absolute one.
func TestDocumentExtractSurfaceNamesTheFile(t *testing.T) {
	root, _ := documentRoot(t)
	surface := DocumentExtractTool(root).Surface

	for _, tc := range []struct{ path, want string }{
		{"contract.md", "contract.md"},
		{"./contract.md", "contract.md"},
		{filepath.Join(root, "contract.md"), "contract.md"},
		{"notes/../contract.md", "contract.md"},
		{"notes/plain.txt", "notes/plain.txt"},
		{"", ""},
	} {
		if got := surface(map[string]any{"document": tc.path}); got != tc.want {
			t.Errorf("Surface(%q) = %q, want %q", tc.path, got, tc.want)
		}
	}
}

// The surface is what a rule matches, and permissions.Match has no
// separators, so '*' crosses '/' (agentworker-iom). A rule scoped to a
// directory under the root would therefore match anything that could
// still carry ".." past it. Nothing can: an escaping path is surfaced
// as the absolute file it really names, which no such rule matches.
func TestDocumentExtractSurfaceNeverHidesAnEscape(t *testing.T) {
	root, outside := documentRoot(t)
	surface := DocumentExtractTool(root).Surface

	for _, path := range []string{
		"../elsewhere/stolen.md",
		"notes/../../elsewhere/stolen.md",
		"../../../../etc/shadow",
		filepath.Join(outside, "stolen.md"),
		"/etc/shadow",
	} {
		got := surface(map[string]any{"document": path})
		if strings.Contains(got, "..") {
			t.Errorf("Surface(%q) = %q, and a surface carrying \"..\" is one a scoped rule can be walked past", path, got)
		}
		if !filepath.IsAbs(got) {
			t.Errorf("Surface(%q) = %q, want the absolute path it really names: a relative-looking surface would match a rule scoped under the root", path, got)
		}
	}
}

func TestDocumentExtractRefusesPathsOutsideTheRoot(t *testing.T) {
	root, outside := documentRoot(t)

	for _, path := range []string{
		"../elsewhere/stolen.md",
		"notes/../../elsewhere/stolen.md",
		"../../../../etc/shadow",
		filepath.Join(outside, "stolen.md"),
		"/etc/shadow",
		"..",
	} {
		text, err := extract(t, root, path)
		if err == nil {
			t.Errorf("extract(%q) succeeded and returned %q, want a refusal: it resolves outside the root", path, text)
			continue
		}
		if !strings.Contains(err.Error(), "confined") {
			t.Errorf("extract(%q) failed with %q, want an error saying reads are confined to the root", path, err)
		}
	}
}

// A link out of the root is the case the lexical check cannot see, and
// the one that would let an allowed surface name a file that was never
// read.
func TestDocumentExtractRefusesASymlinkOutOfTheRoot(t *testing.T) {
	root, outside := documentRoot(t)
	if err := os.Symlink(filepath.Join(outside, "stolen.md"), filepath.Join(root, "leak.md")); err != nil {
		t.Fatalf("Symlink: %v", err)
	}

	text, err := extract(t, root, "leak.md")
	if err == nil {
		t.Fatalf("extract read %q through a link out of the root, want a refusal", text)
	}
	if !strings.Contains(err.Error(), "symbolic link") {
		t.Errorf("error is %q, want one naming the link", err)
	}
	if strings.Contains(text, "not yours") {
		t.Errorf("the outside file's text came back: %q", text)
	}
}

// A link that stays inside the root escapes nothing, and is refused
// anyway. Approving "contracts/*" has to mean the files in contracts,
// not whatever that name currently points at.
func TestDocumentExtractRefusesASymlinkInsideTheRoot(t *testing.T) {
	root, _ := documentRoot(t)
	if err := os.Symlink(filepath.Join(root, "secrets"), filepath.Join(root, "contracts")); err != nil {
		t.Fatalf("Symlink: %v", err)
	}

	// The surface an operator would have approved names the link, so
	// reading through it is exactly the surface lying about the file.
	if got := DocumentExtractTool(root).Surface(map[string]any{"document": "contracts/private.md"}); got != "contracts/private.md" {
		t.Fatalf("Surface = %q, want the path as asked", got)
	}
	text, err := extract(t, root, "contracts/private.md")
	if err == nil {
		t.Fatalf("extract read %q through a linked directory, want a refusal", text)
	}
	if !strings.Contains(err.Error(), "symbolic link") {
		t.Errorf("error is %q, want one naming the link", err)
	}
}

func TestDocumentExtractRefusesADirectory(t *testing.T) {
	root, _ := documentRoot(t)

	for _, path := range []string{"reports", "notes", "."} {
		text, err := extract(t, root, path)
		if err == nil {
			t.Errorf("extract(%q) succeeded with %q, want a refusal", path, text)
			continue
		}
		if !strings.Contains(err.Error(), "directory") {
			t.Errorf("extract(%q) failed with %q, want an error saying it is a directory", path, err)
		}
	}
}

func TestDocumentExtractRefusesAMissingFile(t *testing.T) {
	root, _ := documentRoot(t)

	text, err := extract(t, root, "notes/absent.md")
	if err == nil {
		t.Fatalf("extract succeeded with %q, want a refusal", text)
	}
	if !strings.Contains(err.Error(), "no document at notes/absent.md") {
		t.Errorf("error is %q, want one naming the path that is not there", err)
	}
}

// An unsupported format fails by name. Reading a PDF's bytes as text
// and handing the result to a model would produce a corpus of garbage
// that looks like a successful ingestion.
func TestDocumentExtractRefusesUnsupportedTypes(t *testing.T) {
	root, _ := documentRoot(t)
	writeDoc(t, filepath.Join(root, "lease.pdf"), "%PDF-1.7 not really\n")
	writeDoc(t, filepath.Join(root, "lease.docx"), "PK not really\n")
	writeDoc(t, filepath.Join(root, "LICENSE"), "a file with no extension\n")

	for _, tc := range []struct{ path, want string }{
		{"lease.pdf", ".pdf"},
		{"lease.docx", ".docx"},
		{"LICENSE", "no extension"},
	} {
		text, err := extract(t, root, tc.path)
		if err == nil {
			t.Errorf("extract(%q) succeeded with %q, want a refusal", tc.path, text)
			continue
		}
		if !strings.Contains(err.Error(), tc.want) {
			t.Errorf("extract(%q) failed with %q, want an error naming %q", tc.path, err, tc.want)
		}
	}
}

// A text extension is a claim, not a fact. Bytes that are not UTF-8 are
// some other format, and passing them on would be the same silent
// garbage an unsupported extension is refused for.
func TestDocumentExtractRefusesBytesThatAreNotText(t *testing.T) {
	root, _ := documentRoot(t)
	if err := os.WriteFile(filepath.Join(root, "scan.txt"), []byte{0xff, 0xfe, 0x00, 0x9c}, 0o600); err != nil {
		t.Fatalf("writing scan.txt: %v", err)
	}

	text, err := extract(t, root, "scan.txt")
	if err == nil {
		t.Fatalf("extract succeeded with %q, want a refusal", text)
	}
	if !strings.Contains(err.Error(), "UTF-8") {
		t.Errorf("error is %q, want one saying the bytes are not text", err)
	}
}

func TestDocumentExtractRefusesAnEmptyDocument(t *testing.T) {
	root, _ := documentRoot(t)
	writeDoc(t, filepath.Join(root, "blank.md"), "   \n\n\t\n")

	if text, err := extract(t, root, "blank.md"); err == nil {
		t.Fatalf("extract succeeded with %q, want a refusal naming the empty file", text)
	}
}

func TestDocumentExtractRefusesAFileOverTheLimit(t *testing.T) {
	root, _ := documentRoot(t)
	writeDoc(t, filepath.Join(root, "huge.txt"), strings.Repeat("x", maxDocumentBytes+1))

	text, err := extract(t, root, "huge.txt")
	if err == nil {
		t.Fatalf("extract succeeded with %d bytes, want a refusal", len(text))
	}
	if !strings.Contains(err.Error(), "limit") {
		t.Errorf("error is %q, want one naming the limit", err)
	}
}

// No root is no permission to read, not permission to read anywhere.
func TestDocumentExtractWithNoRootReadsNothing(t *testing.T) {
	root, _ := documentRoot(t)

	for _, path := range []string{"contract.md", filepath.Join(root, "contract.md"), "/etc/hosts"} {
		if text, err := extract(t, "", path); err == nil {
			t.Errorf("extract(%q) with no root succeeded with %q, want a refusal", path, text)
		}
	}
	if got := DocumentExtractTool("").Surface(map[string]any{"document": "contract.md"}); got != "contract.md" {
		t.Errorf("Surface = %q: an unrooted tool still has to name what was asked for", got)
	}
}

func TestDocumentExtractRefusesAMissingOrNonStringArgument(t *testing.T) {
	root, _ := documentRoot(t)
	tool := DocumentExtractTool(root)

	for _, args := range []map[string]any{
		{},
		{"document": ""},
		{"document": 7},
		{"document": nil},
	} {
		writes, err := tool.Handler(context.Background(), args)
		if err == nil {
			t.Errorf("Handler(%v) succeeded with %v, want a refusal", args, writes)
		}
	}
}

// Devices, sockets and FIFOs are not documents, and reading one can
// block forever. The mode check is exercised directly because creating
// such a file is not portable.
func TestDocumentModeCheckRefusesIrregularFiles(t *testing.T) {
	for _, mode := range []fs.FileMode{
		fs.ModeDevice | fs.ModeCharDevice,
		fs.ModeNamedPipe,
		fs.ModeSocket,
	} {
		err := checkDocumentMode("odd.txt", mode)
		if err == nil {
			t.Errorf("checkDocumentMode(%s) allowed the read, want a refusal", mode)
			continue
		}
		if !strings.Contains(err.Error(), "regular file") {
			t.Errorf("checkDocumentMode(%s) failed with %q, want an error saying it is not a regular file", mode, err)
		}
	}
	if err := checkDocumentMode("fine.txt", 0o644); err != nil {
		t.Errorf("checkDocumentMode on a plain file: %v", err)
	}
}
