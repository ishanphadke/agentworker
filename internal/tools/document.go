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
// composition root passes the directory holding the agent definition
// being run. That ties the grant to the artifact rather than to wherever
// a shell happened to be, so it is the same grant however the definition
// is invoked, and an operator asking what a definition may read answers
// it by looking at where the definition lives. An empty root reads
// nothing.
//
// A path may be written relative or absolute and both resolve to the
// same file and the same surface, which matters because a rule gating
// one spelling has to gate the other. Anything landing outside root
// after cleaning is refused, whether it got there through ".." segments
// or by being absolute in the first place.
//
// # What containment actually guarantees
//
// The open goes through os.Root, so the kernel rather than a check that
// could be raced is what confines it: a link swapped in behind the
// resolve still cannot reach outside root.
//
// Symbolic links are refused outright, not merely when they escape.
// os.Root would happily follow a link that stays inside root, but a
// "contracts" directory symlinked to "secrets" would then let the
// surface name one file while another is read, which is the whole
// property this tool exists to hold.
//
// A regular file carrying more than one name is refused too. A hard link
// is a second name for bytes that already live somewhere else, and
// nothing about the link records where, so an "innocent.md" hard linked
// to a sibling checkout's file is a regular file inside root by every
// test the kernel can offer. checkNoHardLink says why refusing is the
// call here rather than a note in this comment.
//
// Directories, devices, FIFOs and sockets are refused as well, so a path
// naming /dev/zero fails instead of reading forever.
//
// What that adds up to is narrower than "nothing outside root": the
// bytes come from a file that has exactly one name and that name is
// under root. os.Root does not prohibit crossing a mount point, so a
// filesystem mounted under root is inside root as far as this tool is
// concerned. That is the operator's arrangement of their own disk rather
// than something a model-supplied path can bring about.
//
// # The surface
//
// The Surface is the document's path relative to root, cleaned and
// slash-separated, so a rule reads "document_extract(contracts/*)" and
// the person answering an ask sees which file they are approving.
//
// It is the name the filesystem stores rather than the one the caller
// typed. documentCanonical has the argument, and the short version is
// that permissions.Match compares case-sensitively by documented
// contract while macOS and Windows open a file under several spellings,
// so a surface repeating the caller's spelling would offer a scoped deny
// three strings for one file.
//
// That surface has to be the containment boundary's report, never the
// boundary itself. permissions.Match has no separators, so '*' crosses
// '/' (agentworker-iom) and "document_extract(contracts/*)" would match
// a surface reading "contracts/../../etc/shadow". No such surface can
// be built, because documentSurface resolves the path before reporting
// it and an escape can only ever come back absolute. A name the
// filesystem will not confirm has no surface at all, and the call is
// refused before a rule sees it. The handler then repeats the resolution
// from the raw argument and refuses again before opening anything, the
// same division memory.UpdateMemoryTool uses, where the store's
// validation rather than the surface is the integrity boundary.
func DocumentExtractTool(root string) Tool {
	return Tool{
		Name:        "document_extract",
		Description: "Read a plain-text or Markdown document from disk as text.",
		Repeatable:  true,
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
		SurfaceOrRefuse: func(args map[string]any) (string, error) {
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
// and the absolute path it really resolves to when it does not. It
// returns an error instead when there is no string it can stand behind,
// which refuses the call before a rule sees it (Tool.SurfaceOrRefuse).
//
// Inside the root it is the filesystem's own spelling of that path, for
// the reason documentCanonical gives. A name no file answers to has no
// such spelling, and falls back to the lexical one, which is what the
// read will name in the refusal that follows.
//
// A name the filesystem would not confirm, because a directory on the
// way could not be listed or an entry could not be checked, is refused
// here, naming that component. The only string to fall back on would be
// the caller's own spelling, and a rule matched against that is matched
// against nothing anyone checked: one that happens to fit it would allow
// a read its author never saw, and a scoped deny would be walked past by
// the spelling it does not fit (agentworker-lds). readDocument refuses
// the same name again on its own account, so no bytes come back under
// it whatever reached the handler.
//
// The second form is what keeps the first honest. Reporting an escaping
// path as written would leave ".." sitting in a string rules match
// without separators (agentworker-iom), where "document_extract(notes/*)"
// happily spans a "notes/../../etc/shadow". Resolved, an escape can only
// ever surface as an absolute path, which no rule scoped inside the root
// matches. The handler refuses it either way.
func documentSurface(root, path string) (string, error) {
	if path == "" {
		return "", nil
	}
	if root == "" {
		// Nothing to resolve against, so the surface reports what was
		// asked for. An unrooted tool reads nothing regardless.
		return filepath.ToSlash(filepath.Clean(path)), nil
	}
	if rel, ok := documentRel(root, path); ok {
		canonical, err := documentCanonical(root, rel)
		if err != nil {
			// Links are settled first, as readDocument settles them, so
			// a link os.Root would not look through reports as a link
			// rather than as its "path escapes from parent".
			if err := checkNoSymlink(root, rel); err != nil {
				return "", err
			}
			return "", fmt.Errorf("document_extract refuses %s: %v, so the name cannot be confirmed against the filesystem, and no rule is matched against a spelling it did not confirm", rel, err)
		}
		if canonical != "" {
			return canonical, nil
		}
		return rel, nil
	}
	if !filepath.IsAbs(path) {
		path = filepath.Join(root, path)
	}
	return filepath.ToSlash(filepath.Clean(path)), nil
}

// documentRel resolves path against root and returns it as a cleaned,
// slash-separated relative path, reporting false when it lands outside
// root. A relative path resolves against root and an absolute one has
// to already be inside it, so both spellings of one file produce one
// answer.
//
// This step is lexical only, and deliberately so: it is what decides
// whether a path escapes, and that question has to be answerable for a
// path naming nothing at all. Which file a name inside the root means is
// documentCanonical's, and everything a link or a file mode can do is
// readDocument's to catch.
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

// documentCanonical resolves rel, which documentRel has already placed
// inside root, to the spelling the filesystem itself stores. It returns
// "" when no file there answers to it, and an error when the filesystem
// would not say either way, which canonicalName words by naming the
// component it could not list or check. The two are kept apart because
// they are refused differently: an absent file is missing, and an
// unconfirmable one must not be matched against a rule or read under
// the spelling that was asked for.
//
// This is what keeps the surface and the read talking about one file.
// permissions.Match compares case-sensitively by documented contract,
// which is the right answer on a case-sensitive volume and is not
// something one tool may quietly redefine for every other surface that
// relies on it. But macOS and Windows fold case, and APFS folds Unicode
// normalization as well, so "secrets/private.md", "Secrets/private.md",
// "sEcReTs/PrIvAtE.Md" and a decomposed accent are all one open of one
// file. A surface repeating the caller's spelling therefore hands a rule
// many strings for one file, and "deny document_extract(secrets/*)" is
// walked past by holding down shift.
//
// The filesystem rather than this package decides which names are the
// same name. Each component is looked up by listing its parent and
// matching on file identity, so whatever equivalence the volume applies
// is the equivalence used here, and nothing here has to reimplement case
// folding or Unicode normalization for every filesystem there is.
//
// Every lookup goes through os.Root, so this cannot become a way to
// learn about, or resolve through, anything outside root.
//
// Both the surface and the read call this, on the same root, from the
// same raw argument. Neither takes the other's answer, in keeping with
// the handler being the integrity boundary, so the one thing that could
// still put them out of step is the tree changing underneath both, which
// is the window every re-derivation in this file already has.
func documentCanonical(root, rel string) (string, error) {
	if root == "" || rel == "" || rel == "." {
		return "", nil
	}
	dir, err := os.OpenRoot(root)
	if err != nil {
		return "", fmt.Errorf("cannot open the document root: %w", documentCause(err))
	}
	defer dir.Close()

	parts := strings.Split(rel, "/")
	parent := "."
	for i, part := range parts {
		name, err := canonicalName(dir, parent, part)
		if err != nil || name == "" {
			return "", err
		}
		parts[i] = name
		parent = under(parent, name)
	}
	return strings.Join(parts, "/"), nil
}

// canonicalName returns the name the directory at parent really holds
// for want, which is want itself whenever that is already the stored
// spelling. Otherwise the volume matched some other entry, and the one
// sharing want's identity is that entry. It returns "" when no entry
// answers to want at all, and an error when it could not tell, because
// parent would not list or an entry would not stat. The error names
// what could not be read, and nothing guesses past it: the only thing
// to fall back on would be the caller's own spelling, and that is the
// string a rule would then be matched against (agentworker-lds).
//
// Identity rather than a string comparison is the point: os.SameFile
// asks the same kernel that did the matching, so a volume folding case,
// or normalization, or something neither, all come out right without
// this package holding an opinion about which.
//
// Identity is also what couples this to checkNoHardLink. Every name of
// a hard link shares one identity, so when want is a recased spelling of
// one link, the entry found here can be a sibling under the same inode:
// asked for "TWIN.MD", this can answer "contract.md", and the surface
// then names a file the caller never mentioned. That is harmless today
// only because checkNoHardLink refuses any file with more than one name
// before its bytes are read. Relaxing that refusal reopens this, so it
// cannot be relaxed without this lookup first learning to prefer the
// entry whose name folds to want (agentworker-g42).
//
// It costs one listing of the containing directory per path component,
// paid on every dispatch, because the string a rule is matched against
// has to be the resolved name rather than the asked-for one. A document
// is read once per ingestion rather than in a loop, and the alternative
// price is a bypassable deny.
func canonicalName(dir *os.Root, parent, want string) (string, error) {
	where := parent
	if parent == "." {
		where = "the document root"
	}
	f, err := dir.Open(filepath.FromSlash(parent))
	if err != nil {
		return "", fmt.Errorf("cannot list %s: %w", where, documentCause(err))
	}
	defer f.Close()
	names, err := f.Readdirnames(-1)
	if err != nil {
		return "", fmt.Errorf("cannot list %s: %w", where, documentCause(err))
	}
	if slices.Contains(names, want) {
		return want, nil
	}

	asked, err := dir.Lstat(filepath.FromSlash(under(parent, want)))
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return "", nil
		}
		return "", fmt.Errorf("cannot check %s: %w", under(parent, want), documentCause(err))
	}
	for _, name := range names {
		held, err := dir.Lstat(filepath.FromSlash(under(parent, name)))
		if err != nil {
			// Listed a moment ago and gone now, so it is not what want
			// resolved to. Anything else is a name that could not be
			// checked, and that is not the same as checked and different.
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}
			return "", fmt.Errorf("cannot check %s: %w", under(parent, name), documentCause(err))
		}
		if os.SameFile(asked, held) {
			return name, nil
		}
	}
	return "", fmt.Errorf("nothing listed in %s is the file %s names", where, under(parent, want))
}

// under joins a slash-separated path inside the root to one name below it.
func under(parent, name string) string {
	if parent == "." {
		return name
	}
	return parent + "/" + name
}

// beforeDocumentOpen runs in readDocument's window between its checks
// and its open, and is nil outside tests. readApproved is what closes
// that window, but a guard can be wired so that it never fires (a fresh
// stat at the call site would hand it the swapped file as its own
// approval) and no test that only calls readApproved can see that. A
// test that lands a swap here, on purpose, pins the wiring as well as
// the comparison (agentworker-g42).
var beforeDocumentOpen func()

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

	// Escape first, because it is the one question that has an answer for
	// a path naming nothing, and because refusing it before the tree is
	// touched keeps a path pointing out of the root from reaching any
	// syscall at all.
	rel, ok := documentRel(root, path)
	if !ok {
		return "", fmt.Errorf("document_extract refuses %q: it resolves outside %s, and reads are confined to that directory", path, root)
	}
	// Then the file's own name for itself, so every check below and the
	// open at the end are about the file the surface named rather than
	// about the caller's spelling of it. A name the filesystem would not
	// confirm is kept as asked, for one check more, and then refused.
	canonical, unconfirmed := documentCanonical(root, rel)
	if canonical != "" {
		rel = canonical
	}

	// Links are settled before anything else, so every one of them
	// reports as a link rather than as whatever the confined open makes
	// of it, and so a path that resolves nowhere reports as missing.
	if err := checkNoSymlink(root, rel); err != nil {
		return "", err
	}
	// An unconfirmed name is refused here, before anything is opened.
	// The surface refuses the same name first (see documentSurface), so
	// this is reached when the tree changed between the two, or by a
	// caller that never dispatched. The read holds the line either way.
	if unconfirmed != nil {
		return "", fmt.Errorf("document_extract refuses %s: %v, so the name cannot be confirmed against the filesystem, and nothing is read under a spelling it did not confirm", rel, unconfirmed)
	}

	// os.Root is the enforcement rather than the checks above: it opens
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
		return "", fmt.Errorf("document_extract cannot read %s: %w", rel, documentCause(err))
	}
	if err := checkDocumentMode(rel, info.Mode()); err != nil {
		return "", err
	}
	if err := checkNoHardLink(rel, info); err != nil {
		return "", err
	}

	if err := checkDocumentType(rel); err != nil {
		return "", err
	}
	if beforeDocumentOpen != nil {
		beforeDocumentOpen()
	}
	return readApproved(dir, rel, info)
}

// readApproved opens rel under dir and returns its text, refusing unless
// the file it opens is the one approved describes. The checks in
// readDocument ran against a name, and this runs against the file that
// name opened. Anything that came between the two is a different file
// from the one the mode and link checks passed, so its bytes are not the
// bytes anything approved.
//
// It is its own function so the guard can be driven without a race: a
// test hands it an approved describing some other file, which is what a
// swap between the check and the open looks like from here, and the
// refusal has to follow every time rather than on whichever iteration of
// a loop happened to lose (agentworker-g42).
func readApproved(dir *os.Root, rel string, approved fs.FileInfo) (string, error) {
	f, err := dir.Open(rel)
	if err != nil {
		return "", fmt.Errorf("document_extract cannot open %s: %w", rel, documentCause(err))
	}
	defer f.Close()

	opened, err := f.Stat()
	if err != nil {
		return "", fmt.Errorf("document_extract cannot read %s: %w", rel, documentCause(err))
	}
	if !os.SameFile(approved, opened) {
		return "", fmt.Errorf("document_extract refuses %s: the file it names changed between the check and the open, so what came back would not be what was approved", rel)
	}

	// One byte past the limit, so a file that grew since the mode check
	// is refused rather than silently truncated into a partial document.
	b, err := io.ReadAll(io.LimitReader(f, maxDocumentBytes+1))
	if err != nil {
		return "", fmt.Errorf("document_extract reading %s: %w", rel, documentCause(err))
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

// checkDocumentType refuses an extension this tool does not read, naming
// it. The extension is quoted because a name can end in ".md " or ".MD",
// and an unquoted refusal to read ".md " files reads as a refusal to read
// Markdown. A name ending in a dot has nothing after it to be an
// extension, so it is the no-extension case rather than a file of type
// ".".
func checkDocumentType(rel string) error {
	ext := strings.ToLower(filepath.Ext(rel))
	if slices.Contains(documentTypes, ext) {
		return nil
	}
	if ext == "" || ext == "." {
		return fmt.Errorf("document_extract cannot tell what %s is: it has no extension, and this tool reads only %s", rel, strings.Join(documentTypes, ", "))
	}
	return fmt.Errorf("document_extract does not read %q files, and %s is one: it reads only %s, so convert the document to text first", ext, rel, strings.Join(documentTypes, ", "))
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

// checkNoHardLink refuses a regular file that answers to more than one
// name. A hard link is indistinguishable from the original by design:
// the mode check sees a regular file, os.Root sees a name inside the
// root, and there is nothing on the link recording that its bytes belong
// to a sibling checkout. A link count above one is the only signal the
// filesystem offers.
//
// It is a blunt signal, and refusing on it turns away a legitimately
// hard linked document as well, so this is a trade rather than a reflex.
// It is made this way because the reach is asymmetric. Refusing costs a
// clear error on a file that is rare under a directory of agent
// definitions, and the fix is to copy it. Allowing costs the one
// property the whole tool exists for, since a surface naming
// "innocent.md" would be approved for bytes from anywhere on the volume,
// and the person approving has no way to see it.
//
// Two names both inside root would be harmless, and are refused too. A
// link count cannot say where the other names are, and inventing an
// answer by walking the tree would be both slow and wrong the moment one
// of them sits somewhere unreadable.
//
// Planting the link needs pre-existing state on disk, because no shipped
// tool lets a model create one, so this is a hardening of a bounded
// reach rather than a live hole being plugged.
//
// canonicalName leans on this refusal as well: it matches names on
// identity, which a hard link shares between all of its names, so
// relaxing this reopens the aliasing described there (agentworker-g42).
func checkNoHardLink(rel string, info fs.FileInfo) error {
	n, ok := documentLinkCount(info)
	if !ok || n <= 1 {
		return nil
	}
	return fmt.Errorf("document_extract refuses %s: it is a hard link, one of %d names for the same bytes, and the others may be anywhere on the volume. Copy the document under the root and read the copy", rel, n)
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
		return fmt.Errorf("document_extract cannot resolve %s: %w", rel, documentCause(err))
	}
	if got != want {
		return symlinkError(rel)
	}
	return nil
}

// documentCause strips the absolute path a filesystem error carries,
// leaving the reason. Every refusal in this file names the path relative
// to the root and nothing else, and a wrapped fs.PathError would break
// that discipline for exactly the errors nobody writes a test for: a
// name too long for the filesystem, say, comes back as "lstat
// /home/someone/work/zzz...: file name too long" and tells the caller
// where the root is.
func documentCause(err error) error {
	var pe *fs.PathError
	if errors.As(err, &pe) {
		return pe.Err
	}
	return err
}

func symlinkError(rel string) error {
	return fmt.Errorf("document_extract refuses %s: it is reached through a symbolic link, which would let the approved surface name one file while another is read. Pass the document's real path", rel)
}
