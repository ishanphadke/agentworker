package tools

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/ishanphadke/agentworker/internal/engine"
)

// channelDocumentText is the channel builtin:ingest's extract node
// hands on to chunk_document. internal/subgraphs/ingest.yaml fixes the
// name, so it is a constant here rather than an argument: a subgraph
// has no private state to map it through (agentworker-jws).
const channelDocumentText = "ingest_text"

// maxDocumentBytes bounds one read. The ceiling is not really about
// memory: builtin:ingest spends three super-steps per chunk against
// engine.DefaultMaxSteps, so a document past roughly 500 KB of text
// ends the run at the step ceiling anyway. This is the bound that keeps
// a mistaken path from pulling a multi-gigabyte file into the process
// before anything downstream can object.
const maxDocumentBytes = 4 << 20

// documentTypes are the extensions this tool reads, lower-cased. The
// list is the whole format story: see DocumentExtractTool.
var documentTypes = []string{".markdown", ".md", ".text", ".txt"}

// DocumentExtractTool returns the document_extract tool builtin:ingest
// calls, reading one file under root and writing its text to the
// "ingest_text" channel.
//
// # What it reads
//
// Plain text and Markdown, and nothing else: .txt, .text, .md and
// .markdown, decoded as UTF-8. There is no format decoding of any kind
// here. A PDF, a .docx, an .rtf or a scanned image is refused by name
// rather than read as bytes and passed on as mojibake, and a file whose
// contents are not valid UTF-8 is refused for the same reason. The seed
// case behind agentworker's memory work is a legal form, and a form
// that arrives as a PDF has to be converted to text before this tool
// can see it. A PDF reader would mean a third-party module and a much
// larger parsing surface, so it is deliberately absent rather than
// half-done.
//
// Line endings are handed on exactly as they were read. chunk_document
// is what gives a blank line meaning, and it already normalizes \r\n
// before splitting (agentworker-6us), so doing it here as well would put
// one rule in two packages and hide which one a document went through.
//
// # What it may read
//
// Reading files is a permission surface, so containment is this tool's
// own job. root is the directory every read is confined to, and the
// composition root passes the process working directory: the directory
// a shell would resolve the path against, and the one the operator
// chose by running the binary there. An empty root reads nothing.
//
// A path may be written relative or absolute and both resolve to the
// same file and the same surface, which matters because a rule gating
// one spelling has to gate the other. Anything landing outside root
// after cleaning is refused, whether it got there through ".." segments
// or by being absolute in the first place. So the worst a
// model-supplied path on the ingest_document channel can reach is a
// text file the operator already had under the directory they launched
// from. It cannot reach /etc/shadow, a sibling checkout, or anything
// above root.
//
// Symbolic links are refused outright, not merely when they escape.
// os.Root would happily follow a link that stays inside root, but a
// "contracts" directory symlinked to "secrets" would then let the
// surface name one file while another is read, which is the whole
// property this tool exists to hold. Directories, devices, FIFOs and
// sockets are refused as well, so a path naming /dev/zero fails instead
// of reading forever.
//
// # The surface
//
// The Surface is the document's path relative to root, cleaned and
// slash-separated, so a rule reads "document_extract(contracts/*)" and
// the person answering an ask sees which file they are approving.
//
// That surface has to be the containment boundary's report, never the
// boundary itself. permissions.Match has no separators, so '*' crosses
// '/' (agentworker-iom) and "document_extract(contracts/*)" would match
// a surface reading "contracts/../../etc/shadow". No such surface can
// be built, because documentSurface resolves the path before reporting
// it and an escape can only ever come back absolute. The handler then
// repeats the resolution from the raw argument and refuses again before
// opening anything, the same division memory.UpdateMemoryTool uses,
// where the store's validation rather than the surface is the integrity
// boundary.
func DocumentExtractTool(root string) Tool {
	return Tool{
		Name:        "document_extract",
		Description: "Read a plain-text or Markdown document from disk as text.",
		Parameters: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"document": map[string]any{
					"type":        "string",
					"description": "Path to the document, relative to the directory this tool may read.",
				},
			},
			"required": []any{"document"},
		},
		Surface: func(args map[string]any) string {
			path, _ := args["document"].(string)
			return documentSurface(root, path)
		},
		Handler: func(_ context.Context, args map[string]any) (engine.Writes, error) {
			path, ok := args["document"].(string)
			if !ok && args["document"] != nil {
				return nil, fmt.Errorf("document_extract: argument document is %T, want a path as a string", args["document"])
			}
			text, err := readDocument(root, path)
			if err != nil {
				return nil, err
			}
			return engine.Writes{channelDocumentText: text}, nil
		},
	}
}

// documentSurface builds the string a rule matches and a person reads
// on an ask: the document's path relative to root when it lands inside,
// and the absolute path it really resolves to when it does not.
//
// The second form is what keeps the first honest. Reporting an escaping
// path as written would leave ".." sitting in a string rules match
// without separators (agentworker-iom), where "document_extract(notes/*)"
// happily spans a "notes/../../etc/shadow". Resolved, an escape can only
// ever surface as an absolute path, which no rule scoped inside the root
// matches. The handler refuses it either way.
func documentSurface(root, path string) string {
	if path == "" {
		return ""
	}
	if root == "" {
		// Nothing to resolve against, so the surface reports what was
		// asked for. An unrooted tool reads nothing regardless.
		return filepath.ToSlash(filepath.Clean(path))
	}
	if rel, ok := documentRel(root, path); ok {
		return rel
	}
	if !filepath.IsAbs(path) {
		path = filepath.Join(root, path)
	}
	return filepath.ToSlash(filepath.Clean(path))
}

// documentRel resolves path against root and returns it as a cleaned,
// slash-separated relative path, reporting false when it lands outside
// root. A relative path resolves against root and an absolute one has
// to already be inside it, so both spellings of one file produce one
// answer.
//
// This is lexical only. It never touches the filesystem, because
// Surface is called on every dispatch and a surface that stats would
// both cost a syscall per permission check and report a different
// answer than the read that follows. Everything a link or a file mode
// can do is readDocument's to catch.
func documentRel(root, path string) (string, bool) {
	if root == "" || path == "" {
		return "", false
	}
	abs := path
	if !filepath.IsAbs(abs) {
		abs = filepath.Join(root, abs)
	}
	rel, err := filepath.Rel(filepath.Clean(root), filepath.Clean(abs))
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", false
	}
	return filepath.ToSlash(rel), true
}

// readDocument performs the read the handler was asked for, refusing
// everything DocumentExtractTool's doc says it refuses. It re-derives
// the path from the raw argument rather than trusting anything the
// surface computed.
func readDocument(root, path string) (string, error) {
	if root == "" {
		return "", fmt.Errorf("document_extract has no document root wired, so there is nothing it may read")
	}
	if path == "" {
		return "", fmt.Errorf("document_extract needs a document path")
	}
	rel, ok := documentRel(root, path)
	if !ok {
		return "", fmt.Errorf("document_extract refuses %q: it resolves outside %s, and reads are confined to that directory", path, root)
	}

	// Links are settled before anything else, so every one of them
	// reports as a link rather than as whatever the confined open makes
	// of it, and so a path that resolves nowhere reports as missing.
	if err := checkNoSymlink(root, rel); err != nil {
		return "", err
	}

	// os.Root is the enforcement rather than the check above: it opens
	// through the kernel's own confinement, so a link swapped in after
	// the resolve still cannot reach outside root.
	dir, err := os.OpenRoot(root)
	if err != nil {
		return "", fmt.Errorf("document_extract cannot open its document root %s: %w", root, err)
	}
	defer dir.Close()

	info, err := dir.Lstat(rel)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return "", fmt.Errorf("document_extract: there is no document at %s", rel)
		}
		return "", fmt.Errorf("document_extract cannot read %s: %w", rel, err)
	}
	if err := checkDocumentMode(rel, info.Mode()); err != nil {
		return "", err
	}

	ext := strings.ToLower(filepath.Ext(rel))
	if !slices.Contains(documentTypes, ext) {
		if ext == "" {
			return "", fmt.Errorf("document_extract cannot tell what %s is: it has no extension, and this tool reads only %s", rel, strings.Join(documentTypes, ", "))
		}
		return "", fmt.Errorf("document_extract does not read %s files, and %s is one: it reads only %s, so convert the document to text first", ext, rel, strings.Join(documentTypes, ", "))
	}

	f, err := dir.Open(rel)
	if err != nil {
		return "", fmt.Errorf("document_extract cannot open %s: %w", rel, err)
	}
	defer f.Close()

	// One byte past the limit, so a file that grew since the mode check
	// is refused rather than silently truncated into a partial document.
	b, err := io.ReadAll(io.LimitReader(f, maxDocumentBytes+1))
	if err != nil {
		return "", fmt.Errorf("document_extract reading %s: %w", rel, err)
	}
	if len(b) > maxDocumentBytes {
		return "", fmt.Errorf("document_extract: %s is over the %d byte limit this tool reads", rel, maxDocumentBytes)
	}
	if !utf8.Valid(b) {
		return "", fmt.Errorf("document_extract: %s is not valid UTF-8 text, so it is some other format under a text extension", rel)
	}
	if strings.TrimSpace(string(b)) == "" {
		return "", fmt.Errorf("document_extract: %s holds no text", rel)
	}
	return string(b), nil
}

// checkDocumentMode refuses everything that is not a plain file, naming
// what it found. A directory gets its own wording because it is the
// ordinary mistake with an obvious fix. So does a symlink, which
// checkNoSymlink has already refused by the time this runs and which
// reaches here only when one was swapped in behind the resolve.
func checkDocumentMode(rel string, mode fs.FileMode) error {
	switch {
	case mode.IsRegular():
		return nil
	case mode.IsDir():
		return fmt.Errorf("document_extract: %s is a directory, and this tool reads one document at a time", rel)
	case mode&fs.ModeSymlink != 0:
		return symlinkError(rel)
	default:
		return fmt.Errorf("document_extract refuses %s: it is not a regular file but a %s", rel, mode.Type())
	}
}

// checkNoSymlink refuses a path reached through a link in any component
// below root, and reports a path that resolves to nothing as missing.
// os.Root only objects to a link that escapes root, so this is also
// what catches the link that stays inside: without it a "contracts"
// directory linked to "secrets" would read one file under the surface
// of another.
//
// Resolving here is safe despite EvalSymlinks being unconfined, because
// what it is given is already lexically inside root and what it returns
// is only ever compared, never opened.
func checkNoSymlink(root, rel string) error {
	realRoot, err := filepath.EvalSymlinks(root)
	if err != nil {
		return fmt.Errorf("document_extract cannot resolve its document root %s: %w", root, err)
	}
	want := filepath.Join(realRoot, filepath.FromSlash(rel))
	got, err := filepath.EvalSymlinks(want)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("document_extract: there is no document at %s", rel)
		}
		return fmt.Errorf("document_extract cannot resolve %s: %w", rel, err)
	}
	if got != want {
		return symlinkError(rel)
	}
	return nil
}

func symlinkError(rel string) error {
	return fmt.Errorf("document_extract refuses %s: it is reached through a symbolic link, which would let the approved surface name one file while another is read. Pass the document's real path", rel)
}
