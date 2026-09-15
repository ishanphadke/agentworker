package tools

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/permissions"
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
	surface := DocumentExtractTool(root).SurfaceOrRefuse

	for _, tc := range []struct{ path, want string }{
		{"contract.md", "contract.md"},
		{"./contract.md", "contract.md"},
		{filepath.Join(root, "contract.md"), "contract.md"},
		{"notes/../contract.md", "contract.md"},
		{"notes/plain.txt", "notes/plain.txt"},
		{"", ""},
	} {
		got, err := surface(map[string]any{"document": tc.path})
		if err != nil {
			t.Errorf("Surface(%q) refused: %v, want %q", tc.path, err, tc.want)
			continue
		}
		if got != tc.want {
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
	surface := DocumentExtractTool(root).SurfaceOrRefuse

	for _, path := range []string{
		"../elsewhere/stolen.md",
		"notes/../../elsewhere/stolen.md",
		"../../../../etc/shadow",
		filepath.Join(outside, "stolen.md"),
		"/etc/shadow",
	} {
		got, err := surface(map[string]any{"document": path})
		if err != nil {
			t.Errorf("Surface(%q) refused: %v, want the absolute path it really names", path, err)
			continue
		}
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

	// A surface naming the link is one an operator would approve for a
	// read of some other file, and os.Root will not look through an
	// absolute link to confirm the name below it, so there is no surface
	// here at all: the call is refused before anyone is asked, and the
	// refusal names the link rather than os.Root's view of it.
	if got, err := DocumentExtractTool(root).SurfaceOrRefuse(map[string]any{"document": "contracts/private.md"}); err == nil || !strings.Contains(err.Error(), "symbolic link") {
		t.Fatalf("Surface = %q, %v; want a refusal naming the link", got, err)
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
	if got, err := DocumentExtractTool("").SurfaceOrRefuse(map[string]any{"document": "contract.md"}); err != nil || got != "contract.md" {
		t.Errorf("Surface = %q, %v: an unrooted tool still has to name what was asked for", got, err)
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

// documentRunner builds the chokepoint a real call goes through: the tool
// in a registry, behind a ToolRunner holding the rules. A test that only
// calls Surface or Handler is testing a half of the check, and the half it
// leaves out is where a bypass hides.
func documentRunner(t *testing.T, root string, deny, allow []string) (*ToolRunner, *spyRecorder) {
	t.Helper()
	reg := NewRegistry()
	if err := reg.Register(DocumentExtractTool(root)); err != nil {
		t.Fatalf("Register: %v", err)
	}
	rec := &spyRecorder{}
	tr, err := NewToolRunner(reg, mustRuleSet(t, deny, nil, allow), rec)
	if err != nil {
		t.Fatalf("NewToolRunner: %v", err)
	}
	return tr, rec
}

// dispatchDocument makes the call an agent loop makes once a model has
// named the tool and a path. The context carries a thread id because
// every verdict is recorded, and a span without one does not validate.
func dispatchDocument(t *testing.T, ctx context.Context, tr *ToolRunner, path string) (engine.Writes, *Ask, error) {
	t.Helper()
	return tr.Dispatch(ctx, Call{Tool: "document_extract", Args: map[string]any{"document": path}})
}

// sameFileUnderAnotherName reports whether the volume holding root resolves
// spelling to the file at real, which is what makes a scoped deny bypassable
// by re-spelling. macOS and Windows do, most Linux volumes do not, and the
// cases below are only meaningful where it does.
func sameFileUnderAnotherName(t *testing.T, root, real, spelling string) bool {
	t.Helper()
	a, err := os.Lstat(filepath.Join(root, filepath.FromSlash(real)))
	if err != nil {
		t.Fatalf("Lstat %s: %v", real, err)
	}
	b, err := os.Lstat(filepath.Join(root, filepath.FromSlash(spelling)))
	if err != nil {
		return false
	}
	return os.SameFile(a, b)
}

// A deny rule is matched against the surface, and permissions.Match is
// case-sensitive by documented contract. So on any volume that folds case,
// the surface has to name the file the read will actually reach: reporting
// the caller's spelling lets "deny document_extract(secrets/*)" be walked
// straight past by capitalising the directory.
func TestDocumentExtractDispatchDeniesEveryCaseOfADeniedPath(t *testing.T) {
	ctx := threadContext(t, "docs-case")
	root, _ := documentRoot(t)
	tr, rec := documentRunner(t, root,
		[]string{"document_extract(secrets/*)"},
		[]string{"document_extract(*)"})

	for _, spelling := range []string{
		"secrets/private.md",
		"Secrets/private.md",
		"SECRETS/private.md",
		"sEcReTs/PrIvAtE.Md",
	} {
		if !sameFileUnderAnotherName(t, root, "secrets/private.md", spelling) {
			continue
		}
		writes, ask, err := dispatchDocument(t, ctx, tr, spelling)
		var denied *DeniedError
		if !errors.As(err, &denied) {
			t.Errorf("Dispatch(%q) = writes %v, ask %v, err %v; want a DeniedError: it names the file secrets/* denies", spelling, writes, ask, err)
			continue
		}
		if denied.Surface != "secrets/private.md" {
			t.Errorf("Dispatch(%q) denied at surface %q, want %q: the surface has to name the file whose bytes the read would return", spelling, denied.Surface, "secrets/private.md")
		}
	}
	for _, span := range rec.all() {
		if span.Verdict != permissions.VerdictDeny {
			t.Errorf("recorded span %+v, want every one of them a deny", span)
		}
	}
}

// The same hole, reached by writing the accent differently. Composed and
// decomposed spellings of one name are one file on APFS, and two different
// strings to a rule.
func TestDocumentExtractDispatchDeniesADifferentlyNormalizedSpelling(t *testing.T) {
	const (
		composed   = "secrets/caf\u00e9.md"
		decomposed = "secrets/cafe\u0301.md"
	)
	ctx := threadContext(t, "docs-normalization")
	root, _ := documentRoot(t)
	writeDoc(t, filepath.Join(root, filepath.FromSlash(composed)), "the private one\n")
	if !sameFileUnderAnotherName(t, root, composed, decomposed) {
		t.Skip("this volume keeps the two normalizations apart, so the decomposed spelling names no file")
	}

	tr, _ := documentRunner(t, root,
		[]string{"document_extract(" + composed + ")"},
		[]string{"document_extract(*)"})

	writes, ask, err := dispatchDocument(t, ctx, tr, decomposed)
	var denied *DeniedError
	if !errors.As(err, &denied) {
		t.Fatalf("Dispatch(decomposed) = writes %v, ask %v, err %v; want a DeniedError: it is the same file the rule names", writes, ask, err)
	}
	if denied.Surface != composed {
		t.Errorf("denied at surface %q, want %q", denied.Surface, composed)
	}
}

// A hard link is a second name for bytes that live somewhere else, and
// nothing about the link records where. The mode check sees a regular
// file, os.Root sees a name inside the root, and the read hands over a
// sibling checkout's contents under a surface that names neither.
func TestDocumentExtractRefusesAHardLinkToOutsideTheRoot(t *testing.T) {
	root, outside := documentRoot(t)
	if err := os.Link(filepath.Join(outside, "stolen.md"), filepath.Join(root, "innocent.md")); err != nil {
		t.Skipf("this volume will not hard link: %v", err)
	}

	text, err := extract(t, root, "innocent.md")
	if err == nil {
		t.Fatalf("extract read %q through a hard link to a file outside the root, want a refusal", text)
	}
	if strings.Contains(text, "not yours") {
		t.Errorf("the outside file's text came back: %q", text)
	}
	if !strings.Contains(err.Error(), "hard link") {
		t.Errorf("error is %q, want one naming the link", err)
	}
}

// Every other refusal names the relative path and nothing else. These
// three used to leak either an unreadable extension or the absolute root.
func TestDocumentExtractErrorsStayReadableAndRelative(t *testing.T) {
	root, _ := documentRoot(t)
	writeDoc(t, filepath.Join(root, "space.md "), "trailing space in the name\n")
	writeDoc(t, filepath.Join(root, "trailingdot.md."), "trailing dot in the name\n")
	long := strings.Repeat("z", 4096) + ".md"

	for _, tc := range []struct {
		path           string
		want, unwanted string
		reason         string
	}{
		{path: "space.md ", want: `".md "`, unwanted: "", reason: "an extension that is only visibly odd when it is quoted"},
		{path: "trailingdot.md.", want: "no extension", unwanted: "read . files", reason: "a trailing dot is not an extension"},
		{path: long, want: "file name too long", unwanted: root, reason: "no refusal may name the absolute root"},
	} {
		_, err := extract(t, root, tc.path)
		if err == nil {
			t.Errorf("extract(%.30q) succeeded, want a refusal", tc.path)
			continue
		}
		if !strings.Contains(err.Error(), tc.want) {
			t.Errorf("extract(%.30q) failed with %q, want it to contain %q: %s", tc.path, err, tc.want, tc.reason)
		}
		if tc.unwanted != "" && strings.Contains(err.Error(), tc.unwanted) {
			t.Errorf("extract(%.30q) failed with %q, which must not contain %q: %s", tc.path, err, tc.unwanted, tc.reason)
		}
	}
}

// A rule scoped inside the root must not be reachable by a path that
// leaves it. The surface of an escape is the absolute file it really
// names, so "notes/*" cannot span it however the '..' are arranged, and
// permissions.Match having no separators (agentworker-iom) does not help
// the caller. Nothing is allowed, and nothing is read.
func TestDocumentExtractDispatchLeavesAnEscapeOutsideEveryScopedRule(t *testing.T) {
	ctx := threadContext(t, "docs-escape")
	root, outside := documentRoot(t)
	tr, rec := documentRunner(t, root, nil, []string{"document_extract(notes/*)"})

	for _, path := range []string{
		"../elsewhere/stolen.md",
		"notes/../../elsewhere/stolen.md",
		"../../../../etc/shadow",
		filepath.Join(outside, "stolen.md"),
		"/etc/shadow",
	} {
		writes, ask, err := dispatchDocument(t, ctx, tr, path)
		if writes != nil {
			t.Errorf("Dispatch(%q) returned writes %v, want none", path, writes)
		}
		if ask == nil {
			t.Errorf("Dispatch(%q) = err %v, want the scoped rule to miss and the call to stop at an ask", path, err)
			continue
		}
		if !filepath.IsAbs(ask.Surface) || strings.Contains(ask.Surface, "..") {
			t.Errorf("Dispatch(%q) asked about %q, want the absolute file it really names", path, ask.Surface)
		}
		if permissions.Match("notes/*", ask.Surface) {
			t.Errorf("the rule notes/* matches the escape surface %q, so a grant inside the root reaches outside it", ask.Surface)
		}
	}
	if spans := rec.all(); len(spans) != 0 {
		t.Errorf("recorded %d spans, want none: an ask is recorded when it is answered", len(spans))
	}
}

// The confinement is os.Root's rather than the checks in front of it, so
// swapping a link in behind those checks must not change what comes back.
// The read either gets the file inside the root or fails, never the file
// outside it.
func TestDocumentExtractNeverEscapesUnderASymlinkSwap(t *testing.T) {
	const (
		iterations = 10000
		inside     = "the one under the root\n"
		stolen     = "not yours"
	)
	root, outside := documentRoot(t)
	target := filepath.Join(root, "swap.md")
	writeDoc(t, target, inside)

	stop := make(chan struct{})
	var swapper sync.WaitGroup
	swapper.Add(1)
	go func() {
		defer swapper.Done()
		link := filepath.Join(outside, "stolen.md")
		for {
			select {
			case <-stop:
				return
			default:
			}
			os.Remove(target)
			os.Symlink(link, target)
			os.Remove(target)
			os.WriteFile(target, []byte(inside), 0o600)
		}
	}()

	var read, escaped, refused int
	for range iterations {
		text, err := extract(t, root, "swap.md")
		switch {
		case err != nil:
			refused++
		case strings.Contains(text, stolen):
			escaped++
		default:
			read++
		}
	}
	close(stop)
	swapper.Wait()

	if escaped != 0 {
		t.Fatalf("%d of %d reads came back with the file outside the root", escaped, iterations)
	}
	t.Logf("%d iterations: %d read the file under the root, %d refused, 0 escaped", iterations, read, refused)
	if refused == 0 {
		t.Error("no iteration hit the swap, so this proved nothing about the race")
	}
}

// reachesTheSameBytes reports whether spelling, relative to root or
// absolute, opens the file at real. It follows links deliberately, because
// the question a bypass turns on is which bytes come back rather than
// which inode the name itself is. A spelling naming nothing answers false,
// which is how a case below is skipped on a volume that keeps the
// spellings apart.
func reachesTheSameBytes(t *testing.T, root, real, spelling string) bool {
	t.Helper()
	want, err := os.Stat(filepath.Join(root, filepath.FromSlash(real)))
	if err != nil {
		t.Fatalf("Stat %s: %v", real, err)
	}
	path := filepath.FromSlash(spelling)
	if !filepath.IsAbs(path) {
		path = filepath.Join(root, path)
	}
	got, err := os.Stat(path)
	if err != nil {
		return false
	}
	return os.SameFile(want, got)
}

// The enumerated-spelling cases above pin the four spellings
// agentworker-9to reported. Its acceptance criterion is wider than that:
// every spelling that reads the file has to be denied, so this states it
// as the property rather than as a list. Anything reaching the secret's
// bytes must come back without them, whether the rule turns it away or
// the handler does.
//
// The corpus mixes the ways a path can be respelled without changing
// which file it opens: letter case, redundant separators, a "." segment,
// ".." bounced off a sibling directory, the absolute form, and links of
// both kinds aimed at the same file.
//
// Each case gets its own root, which is the whole reason this is a table
// of subtests rather than one loop. Hard linking the secret raises its
// link count, and checkNoHardLink then refuses every read of it, so a
// shared root would let the link cases mask the case-folding ones and the
// test would pass against a surface that reports the caller's spelling.
func TestDocumentExtractDispatchReturnsNoDeniedBytesUnderAnySpelling(t *testing.T) {
	const secret = "the private one"
	plain := func(spelling string) func(*testing.T, string) string {
		return func(*testing.T, string) string { return spelling }
	}
	under := func(parts ...string) func(*testing.T, string) string {
		return func(_ *testing.T, root string) string {
			return filepath.Join(append([]string{root}, parts...)...)
		}
	}
	linked := func(target, name, spelling string, hard bool) func(*testing.T, string) string {
		return func(t *testing.T, root string) string {
			link := os.Symlink
			if hard {
				link = os.Link
			}
			if err := link(filepath.Join(root, filepath.FromSlash(target)), filepath.Join(root, name)); err != nil {
				t.Skipf("this volume will not make that link: %v", err)
			}
			return spelling
		}
	}

	reached, reachedPlain, wantPlain := 0, 0, 0
	cases := []struct {
		name string
		// folds marks a spelling that only names the file on a volume
		// that folds letter case. A case-sensitive volume resolves it to
		// nothing, which is the volume's answer and not a defect.
		folds bool
		build func(*testing.T, string) string
	}{
		{"as written", false, plain("secrets/private.md")},
		{"leading capital", true, plain("Secrets/private.md")},
		{"shouted", true, plain("SECRETS/private.md")},
		{"alternating", true, plain("sEcReTs/PrIvAtE.Md")},
		{"file shouted", true, plain("secrets/PRIVATE.MD")},
		{"dot segment", false, plain("./secrets/private.md")},
		{"doubled separator", false, plain("secrets//private.md")},
		{"bounced off a sibling", false, plain("notes/../secrets/private.md")},
		{"bounced and recased", true, plain("NOTES/../SECRETS/private.md")},
		{"bounced, dotted and recased", true, plain("reports/../secrets/./Private.MD")},
		{"absolute recased", true, under("Secrets", "private.md")},
		{"absolute bounced", true, under("notes", "..", "SECRETS", "private.md")},
		{"through a linked directory", false, linked("secrets", "alias", "alias/private.md", false)},
		{"through a recased linked directory", true, linked("secrets", "alias", "ALIAS/private.md", false)},
		{"through a linked file", false, linked("secrets/private.md", "direct.md", "direct.md", false)},
		{"through a recased linked file", true, linked("secrets/private.md", "direct.md", "DIRECT.MD", false)},
		{"through a hard link", false, linked("secrets/private.md", "twin.md", "twin.md", true)},
		{"through a recased hard link", true, linked("secrets/private.md", "twin.md", "TWIN.MD", true)},
	}
	for _, tc := range cases {
		if !tc.folds {
			wantPlain++
		}
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := threadContext(t, "docs-spellings")
			root, _ := documentRoot(t)
			spelling := tc.build(t, root)
			if !reachesTheSameBytes(t, root, "secrets/private.md", spelling) {
				t.Skipf("this volume does not resolve %q to the file, so there is nothing to deny", spelling)
			}
			reached++
			if !tc.folds {
				reachedPlain++
			}

			runner, _ := documentRunner(t, root,
				[]string{"document_extract(secrets/*)"},
				[]string{"document_extract(*)"})
			writes, ask, err := dispatchDocument(t, ctx, runner, spelling)
			if err == nil {
				t.Errorf("Dispatch(%q) succeeded with %v, want a refusal: it reads the file secrets/* denies", spelling, writes)
			}
			if ask != nil {
				t.Errorf("Dispatch(%q) asked %v, want a refusal without a prompt", spelling, ask)
			}
			if text, _ := writes[channelDocumentText].(string); strings.Contains(text, secret) {
				t.Errorf("Dispatch(%q) handed back the denied file's text %q", spelling, text)
			}
		})
	}
	// The guard measures what this volume can host, not a fixed fraction
	// of the corpus. reachesTheSameBytes asks the filesystem, not the code
	// under test, so a spelling that does not resolve is the volume
	// declining to host that attack rather than a defect: a case-sensitive
	// volume names no file for eleven of these, and CI runs on one.
	//
	// What must hold everywhere is the spellings that need no case fold.
	// If one of those stops naming the file the corpus has quietly stopped
	// testing, which is the failure this guard exists to catch.
	if reachedPlain < wantPlain {
		t.Fatalf("only %d of %d case-independent spellings reached the file, so this proved almost nothing", reachedPlain, wantPlain)
	}
	t.Logf("%d of %d spellings resolved to the file on this volume", reached, len(cases))
}

// agentworker-vzy stated as the property: no spelling of a hard link may
// hand back bytes from outside the root. The link is the whole attack, so
// the case-differing spellings matter here too. Canonicalization resolves
// them by file identity, and every name of a hard link shares one identity,
// so the surface can name a sibling of the link rather than the link
// itself. What has to hold either way is that the outside file's text does
// not come back.
func TestDocumentExtractReturnsNoOutsideBytesThroughAnyHardLink(t *testing.T) {
	const stolen = "not yours"
	root, outside := documentRoot(t)
	if err := os.Link(filepath.Join(outside, "stolen.md"), filepath.Join(root, "innocent.md")); err != nil {
		t.Skipf("this volume will not hard link: %v", err)
	}
	if err := os.Link(filepath.Join(outside, "stolen.md"), filepath.Join(root, "notes", "buried.md")); err != nil {
		t.Fatalf("Link into a subdirectory: %v", err)
	}

	for _, spelling := range []string{
		"innocent.md",
		"INNOCENT.MD",
		"Innocent.Md",
		"./innocent.md",
		"notes/buried.md",
		"NOTES/BURIED.MD",
		"notes/../notes/Buried.md",
		filepath.Join(root, "Innocent.md"),
	} {
		if !reachesTheSameBytes(t, root, "innocent.md", spelling) {
			continue
		}
		text, err := extract(t, root, spelling)
		if err == nil {
			t.Errorf("extract(%q) read %q through a hard link to a file outside the root, want a refusal", spelling, text)
		}
		if strings.Contains(text, stolen) {
			t.Errorf("extract(%q) handed back the outside file's text %q", spelling, text)
		}
	}
}

// A directory the process may traverse but not list is the one shape that
// defeats canonicalization: documentCanonical resolves each component by
// listing its parent, so it has no answer here and documentSurface falls
// back to the caller's own spelling. The permission layer is then matching
// a string the caller chose, and a scoped deny is matched past.
//
// No bytes cross, because os.Root cannot traverse a directory it cannot
// open for reading either, so the read fails where the surface did. That
// is the property worth pinning, since it holds whatever the surface says.
// What the surface says, and what the trace records, is the next test
// but one's to assert.
func TestDocumentExtractReturnsNoBytesWhenItCannotNameTheFile(t *testing.T) {
	const secret = "the private one"
	ctx := threadContext(t, "docs-unlistable")
	root, _ := documentRoot(t)
	secrets := filepath.Join(root, "secrets")
	if err := os.Chmod(secrets, 0o111); err != nil {
		t.Skipf("this volume will not drop read permission: %v", err)
	}
	t.Cleanup(func() { os.Chmod(secrets, 0o755) })
	if _, err := os.ReadDir(secrets); err == nil {
		t.Skip("this volume lists a directory with no read bit, so there is nothing to prove here")
	}

	runner, _ := documentRunner(t, root,
		[]string{"document_extract(secrets/*)"},
		[]string{"document_extract(*)"})
	for _, spelling := range []string{"secrets/private.md", "Secrets/private.md", "SECRETS/private.md"} {
		writes, _, err := dispatchDocument(t, ctx, runner, spelling)
		if err == nil {
			t.Errorf("Dispatch(%q) succeeded with %v, want a refusal", spelling, writes)
		}
		if text, _ := writes[channelDocumentText].(string); strings.Contains(text, secret) {
			t.Errorf("Dispatch(%q) handed back the denied file's text %q", spelling, text)
		}
	}
}

// The handler re-derives the canonical name rather than taking the one
// the surface computed, which is what keeps the two halves independent.
// Nothing above notices if it stops, because the volume folds the
// caller's spelling to the same file and the same bytes come back either
// way. What does change is the name every refusal below the resolve
// prints, so a refusal naming the caller's spelling is the visible end of
// the handler trusting it.
func TestDocumentExtractRefusalsNameTheStoredSpelling(t *testing.T) {
	root, _ := documentRoot(t)
	writeDoc(t, filepath.Join(root, "secrets", "Empty.md"), "\n\n")
	const asked = "SECRETS/EMPTY.MD"
	const stored = "secrets/Empty.md"
	if !reachesTheSameBytes(t, root, stored, asked) {
		t.Skip("this volume keeps the two spellings apart, so there is one name here and nothing to canonicalize")
	}

	_, err := extract(t, root, asked)
	if err == nil {
		t.Fatal("extract succeeded on an empty document, want a refusal")
	}
	if !strings.Contains(err.Error(), stored) {
		t.Errorf("error is %q, want one naming %q: a refusal has to name the file, not the spelling it was asked for", err, stored)
	}
	if strings.Contains(err.Error(), asked) {
		t.Errorf("error is %q, and it repeats the caller's spelling %q", err, asked)
	}
}

// The check-to-open guard compares the file the checks passed with the
// file the open returned, so a swap between the two is refused rather
// than read under the approved name. The swap is made deterministic
// here: the approved FileInfo is taken, another file is renamed over the
// name, and readApproved is handed both. That is exactly what the guard
// sees when a swap lands in the window, without a loop that has to lose
// the race to prove anything (agentworker-g42).
func TestDocumentExtractRefusesAFileSwappedBetweenTheCheckAndTheOpen(t *testing.T) {
	root, _ := documentRoot(t)
	dir, err := os.OpenRoot(root)
	if err != nil {
		t.Fatalf("OpenRoot: %v", err)
	}
	defer dir.Close()

	approved, err := dir.Lstat("contract.md")
	if err != nil {
		t.Fatalf("Lstat: %v", err)
	}
	writeDoc(t, filepath.Join(root, "other.md"), "the other one\n")
	if err := os.Rename(filepath.Join(root, "other.md"), filepath.Join(root, "contract.md")); err != nil {
		t.Fatalf("Rename: %v", err)
	}

	text, err := readApproved(dir, "contract.md", approved)
	if err == nil {
		t.Fatalf("readApproved read %q from a file swapped in after the check, want a refusal", text)
	}
	if !strings.Contains(err.Error(), "changed between the check and the open") {
		t.Errorf("error is %q, want one saying the file changed between the check and the open", err)
	}

	// The guard refuses the swap, not the file: checked again as it now
	// stands, the same name reads.
	current, err := dir.Lstat("contract.md")
	if err != nil {
		t.Fatalf("Lstat after the swap: %v", err)
	}
	text, err = readApproved(dir, "contract.md", current)
	if err != nil {
		t.Fatalf("readApproved with the current file's own info: %v", err)
	}
	if !strings.Contains(text, "the other one") {
		t.Errorf("readApproved = %q, want the file now under the name", text)
	}
}

// The guard has to be wired where readDocument opens the file, not only
// correct in readApproved: a fresh stat at the call site would hand
// readApproved the swapped file as its own approval, and the previous
// test, which calls readApproved directly, would never know. This one
// drives the real read through the handler and lands the swap in the
// window itself, through beforeDocumentOpen, so the refusal has to come
// from the wiring readDocument actually has (agentworker-g42).
func TestDocumentExtractRefusesASwapLandedInItsOwnWindow(t *testing.T) {
	root, _ := documentRoot(t)
	writeDoc(t, filepath.Join(root, "other.md"), "the other one\n")
	swapped := false
	beforeDocumentOpen = func() {
		if err := os.Rename(filepath.Join(root, "other.md"), filepath.Join(root, "contract.md")); err != nil {
			t.Fatalf("Rename: %v", err)
		}
		swapped = true
	}
	t.Cleanup(func() { beforeDocumentOpen = nil })

	text, err := extract(t, root, "contract.md")
	if !swapped {
		t.Fatal("the swap never landed, so this proved nothing about the window")
	}
	if err == nil {
		t.Fatalf("extract read %q from a file swapped in between its checks and its open, want a refusal", text)
	}
	if !strings.Contains(err.Error(), "changed between the check and the open") {
		t.Errorf("error is %q, want one saying the file changed between the check and the open", err)
	}
}

// A directory the process may traverse but not list is the one shape
// that defeats canonicalization, and the answer is to refuse rather than
// guess (agentworker-lds): canonicalName cannot list the parent, says
// which one, and readDocument refuses before anything is opened. The
// refusal naming the component is what tells this property apart from
// os.Root failing on its own further down. On this host os.Root also
// will not traverse a 0111 directory, so without the guard the read
// fails anyway, and a message saying only "permission denied" is that
// accident rather than this code holding anything.
//
// This drives the handler directly, past the surface's own refusal of
// the same name, because the handler is the integrity boundary and has
// to hold on its own. The dispatch path is the next test's.
func TestDocumentExtractRefusesANameItCannotConfirm(t *testing.T) {
	const (
		secret = "the private one"
		real   = "secrets/private.md"
	)
	root, _ := documentRoot(t)
	secrets := filepath.Join(root, "secrets")
	// A recased spelling names the file only where the volume folds
	// case, and that is asked before the mode changes, since asking
	// needs the directory open.
	spellings := []string{real}
	for _, recased := range []string{"Secrets/private.md", "SECRETS/private.md"} {
		if sameFileUnderAnotherName(t, root, real, recased) {
			spellings = append(spellings, recased)
		}
	}
	if err := os.Chmod(secrets, 0o111); err != nil {
		t.Skipf("this volume will not drop read permission: %v", err)
	}
	t.Cleanup(func() { os.Chmod(secrets, 0o755) })
	if _, err := os.ReadDir(secrets); err == nil {
		t.Skip("this volume lists a directory with no read bit, so there is nothing to prove here")
	}

	for _, spelling := range spellings {
		text, err := extract(t, root, spelling)
		if err == nil {
			t.Errorf("extract(%q) succeeded with %q, want a refusal", spelling, text)
			continue
		}
		if !strings.Contains(err.Error(), "cannot list secrets") {
			t.Errorf("extract(%q) failed with %q, want it to say the directory could not be listed: a refusal has to name what the filesystem would not confirm rather than fall back to the spelling asked for", spelling, err)
		}
		if strings.Contains(text, secret) {
			t.Errorf("extract(%q) handed back the denied file's text %q", spelling, text)
		}
	}
}

// A directory that lists but will not traverse (0444) leaves the same
// lookup without an answer the other way round: the exact spelling is
// confirmed from the listing alone, and any other needs a stat the
// directory refuses, so it can say neither which file it is nor that it
// is absent. That is an error, not an absence, because an absence would
// let the surface report the spelling asked for. The read refuses it
// either way, one check earlier, when checkNoSymlink cannot resolve the
// path, so this is pinned on documentCanonical directly.
func TestDocumentCanonicalDoesNotGuessWhenItCannotCheckAnEntry(t *testing.T) {
	root, _ := documentRoot(t)
	secrets := filepath.Join(root, "secrets")
	if err := os.Chmod(secrets, 0o444); err != nil {
		t.Skipf("this volume will not drop search permission: %v", err)
	}
	t.Cleanup(func() { os.Chmod(secrets, 0o755) })
	if _, err := os.Lstat(filepath.Join(secrets, "private.md")); err == nil {
		t.Skip("this volume traverses a directory with no search bit, so there is nothing to prove here")
	}

	if got, err := documentCanonical(root, "secrets/private.md"); err != nil || got != "secrets/private.md" {
		t.Errorf("documentCanonical(exact spelling) = %q, %v; want the listing alone to confirm it", got, err)
	}
	for _, spelling := range []string{"secrets/Private.md", "secrets/absent.md"} {
		got, err := documentCanonical(root, spelling)
		if err == nil {
			t.Errorf("documentCanonical(%q) = %q with no error, want a refusal to guess: the entry could not be checked, and that is not the same as absent", spelling, got)
			continue
		}
		if !strings.Contains(err.Error(), "cannot check "+spelling) {
			t.Errorf("documentCanonical(%q) failed with %q, want it to name the entry it could not check", spelling, err)
		}
	}
}

// The other half of agentworker-lds: a name the filesystem will not
// confirm is refused before internal/permissions sees it, and the trace
// says so. With secrets/ traversable but not listable (mode 0111) no
// spelling of the file has a surface, the exact one included, since a
// name is confirmed by listing its directory. Dispatch then reaches no
// verdict, and the span it records is a deny with no rule and no
// surface: not the allow document_extract(*) would give a recased
// spelling, not the deny document_extract(secrets/*) would give the
// exact one, and not the caller's spelling as the string matched,
// because nothing was matched against anything. The refusal itself
// names the directory that could not be listed.
func TestDocumentExtractDispatchRefusesANameItCannotConfirmBeforeAnyVerdict(t *testing.T) {
	const (
		secret = "the private one"
		real   = "secrets/private.md"
	)
	ctx := threadContext(t, "docs-unconfirmed")
	root, _ := documentRoot(t)
	secrets := filepath.Join(root, "secrets")
	spellings := []string{real}
	for _, recased := range []string{"Secrets/private.md", "SECRETS/private.md"} {
		if sameFileUnderAnotherName(t, root, real, recased) {
			spellings = append(spellings, recased)
		}
	}
	if err := os.Chmod(secrets, 0o111); err != nil {
		t.Skipf("this volume will not drop read permission: %v", err)
	}
	t.Cleanup(func() { os.Chmod(secrets, 0o755) })
	if _, err := os.ReadDir(secrets); err == nil {
		t.Skip("this volume lists a directory with no read bit, so there is nothing to prove here")
	}

	tr, rec := documentRunner(t, root,
		[]string{"document_extract(secrets/*)"},
		[]string{"document_extract(*)"})

	for _, spelling := range spellings {
		writes, ask, err := dispatchDocument(t, ctx, tr, spelling)
		if text, _ := writes[channelDocumentText].(string); strings.Contains(text, secret) {
			t.Errorf("Dispatch(%q) handed back the denied file's text %q", spelling, text)
		}
		var denied *DeniedError
		if !errors.As(err, &denied) {
			t.Errorf("Dispatch(%q) = writes %v, ask %v, err %v; want a *DeniedError: the name cannot be confirmed, so the call is refused before any rule sees it", spelling, writes, ask, err)
			continue
		}
		if denied.Rule != nil {
			t.Errorf("Dispatch(%q) was denied by rule %q, want no rule: no surface was built, so no rule was matched", spelling, denied.Rule)
		}
		if !strings.Contains(denied.Reason, "cannot list secrets") {
			t.Errorf("Dispatch(%q) was denied for %q, want a reason naming the directory it could not list", spelling, denied.Reason)
		}
	}

	spans := rec.all()
	if len(spans) != len(spellings) {
		t.Fatalf("recorded %d spans for %d calls, want one per call: a refused call is still traced", len(spans), len(spellings))
	}
	for _, span := range spans {
		if span.Tool != "document_extract" || span.Verdict != permissions.VerdictDeny || span.Rule != nil {
			t.Errorf("recorded span tool=%q verdict=%v rule=%v, want a document_extract deny with no rule: the trace must not claim a verdict that was not reached", span.Tool, span.Verdict, span.Rule)
		}
		if span.Surface != "" {
			t.Errorf("recorded span surface=%q, want none: permissions.Evaluate matched nothing, and a surface on the span says it did", span.Surface)
		}
	}
}
