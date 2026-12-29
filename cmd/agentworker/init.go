package main

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/ishanphadke/agentworker/internal/models"
)

// agentsDirName is the directory under the home that holds the starter
// agent, and where a user's own definitions may go.
const agentsDirName = "agents"

// capabilitiesName is the cache of probe verdicts under the home, keyed by
// model name and holding the digest each verdict was measured on.
const capabilitiesName = "capabilities.json"

// starterAgentName is the shipped sample init copies into the home. It is
// hello-world.yaml and not example.yaml on purpose: hello-world runs end
// to end on a stock build with no model server, which is the state of
// the machine init has just set up, and init prints the run line that
// tries it. example.yaml is the annotated reference for the format and
// needs a model behind its fast alias (agentworker-98s).
const starterAgentName = "hello-world.yaml"

// starterAgent is agents/hello-world.yaml, embedded so the binary can
// write it without the repository on disk. Go's embed cannot reach above
// the package directory, so this is a copy, and TestStarterAgentIsThe
// ShippedSample keeps it byte for byte the sample the repository documents
// and tests.
//
//go:embed hello-world.yaml
var starterAgent []byte

// starterRules is the permissions.yaml a fresh home gets: every section
// present and empty, so the file reads back through readRules as the no
// rules default "agent run" already has, and the comment says what the
// sections mean and where a first rule would go.
const starterRules = `# Permission rules for every run on this machine. "agent run" reads this
# file unless --permissions names another, and layers its --deny, --ask
# and --allow flags on top for the run in front of you.
#
# Rules are grouped by verdict, and deny beats ask beats allow whatever
# order they are written in:
#   deny:  the call is refused
#   ask:   the run parks until a person answers
#   allow: the call runs unattended
#
# A rule is a bare tool name (shell, matching every call to it) or a tool
# scoping a pattern (shell(rm *)). agents/README.md in the repository
# documents the grammar.
#
# No rules is the default, and it fails closed: a call matching nothing is
# an ask, so an unfamiliar graph stops and says what it wanted to do
# instead of doing it. Add allows here as you come to trust them. The
# starter agent's one call, for example:
#
#   allow:
#     - uppercase(hello*)
deny:
ask:
allow:
`

// starterMCP is the mcp.yaml a fresh home gets: a wholly commented
// template, so it reads back through mcp.ReadConfig as the no-servers
// default and a machine that mounts nothing needs no edit. It is its own
// file rather than a section of models.yaml, which the rpn design first
// imagined, because models.yaml is parsed strictly into an aliases-only
// shape and an mcp: key beside the aliases would be rejected. The
// comment explains what a server entry is and how a rule matches a
// mounted tool, since that is the one thing about MCP rules that is not
// the builtin case.
const starterMCP = `# MCP servers this machine mounts. "agent run" and "agent resume" read
# this file; each entry names a stdio server the run starts and asks for
# its tools, which then dispatch through the same permission and span
# chokepoint as the builtins. "agent validate" does not read it and
# starts no server: a graph naming a mounted tool validates with a
# warning that nothing implements the tool, and "agent run" checks the
# call against the server's own schema before its first node. Which
# servers a machine runs is deployment, not workflow, so this lives here
# beside models.yaml and never in a portable agent definition. No servers
# is the default, which is why every line below is a comment.
#
#mcp:
#  docs:
#    command: npx
#    args: ["-y", "@modelcontextprotocol/server-filesystem", "/srv/docs"]
#    repeatable: [read_file]
#
# repeatable lists the tools that are safe to call twice, such as ones
# that only read. If the daemon dies during any other call, it asks you
# before making that call again.
#
# A rule for a mounted tool matches the call's whole argument object as
# canonical JSON, so an exact object names one call:
#   allow:
#     - docs_read({"path":"/srv/docs/intro.md"})
# and denying by one argument's value takes a wildcard, since the surface
# is the whole object:
#   deny:
#     - docs_read(*"path":"/etc/*)
`

// modelsHeader opens every models.yaml init writes. What follows it
// depends on whether anything was probed: see starterModels.
const modelsHeader = `# Model aliases: the names definitions use (model: smart) mapped to the
# models installed on this machine. "agent run" and "agent validate" read
# this file unless --models names another. One level deep: a target is a
# model name, never another alias.
#
`

// detectTimeout bounds the one request that asks whether an Ollama is
// there at all. A refused connection answers at once, and a server that
// takes longer than this to list its models is not one to wait on before
// the directory is even written.
const detectTimeout = 5 * time.Second

// initOptions is everything "init" takes from the command line.
type initOptions struct {
	home     string
	modelURL string
}

func runInit(args []string, stdout, stderr io.Writer) int {
	var o initOptions

	fset := flag.NewFlagSet("init", flag.ContinueOnError)
	fset.SetOutput(stderr)
	fset.Usage = func() {
		fmt.Fprintln(stderr, "usage: agentworker init [flags]")
		fset.PrintDefaults()
	}
	fset.StringVar(&o.home, "home", "", "directory to create and fill (default ~/"+homeName+")")
	fset.StringVar(&o.modelURL, "model-url", "", "base URL of the Ollama to probe, as its OpenAI-compatible endpoint (default "+models.DefaultBaseURL+")")
	if err := fset.Parse(args); err != nil {
		return 2
	}
	if fset.NArg() != 0 {
		fset.Usage()
		return 2
	}

	return initHome(o, stdout, stderr)
}

// initHome creates the home directory "agent run" keeps its state in,
// writes the starters into it, and probes whatever Ollama is reachable so
// models.yaml can name what the machine actually runs.
//
// Starters leave alone any file that is already there. Refusing to
// clobber is the whole point: permissions.yaml in particular is what every
// run on the machine may do, and a second init that rewrote it would
// silently widen or narrow that. So a second init is a no-op that says
// what it kept and exits 0.
//
// The probe is best effort and the directory is not. No model server is
// the ordinary state of a machine nobody has set up, so its absence is
// reported and init still succeeds, and a server that answers for some
// models and not others is reported model by model. The probe comes
// before models.yaml is written because the aliases in it come from the
// probe.
func initHome(o initOptions, stdout, stderr io.Writer) int {
	existed := true
	if dir, err := homeDir(o.home); err == nil {
		_, statErr := os.Stat(dir)
		existed = statErr == nil
	}
	home, err := openHome(o.home)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	if existed {
		fmt.Fprintf(stdout, "home %s (already there)\n", home)
	} else {
		fmt.Fprintf(stdout, "created %s\n", home)
	}

	agentPath := filepath.Join(home, agentsDirName, starterAgentName)
	if _, code := writeStarterReporting(filepath.Join(home, rulesName), []byte(starterRules), stdout, stderr); code != 0 {
		return code
	}
	if _, code := writeStarterReporting(agentPath, starterAgent, stdout, stderr); code != 0 {
		return code
	}

	// An interrupt ends the probe rather than the process: what was
	// measured so far is still cached and reported, and the directory is
	// still finished.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	picks := probeModels(ctx, o, home, stdout, stderr)

	modelsPath := filepath.Join(home, modelsName)
	wrote, code := writeStarterReporting(modelsPath, []byte(starterModels(picks)), stdout, stderr)
	if code != 0 {
		return code
	}
	// Only about a file this init wrote: a kept models.yaml is the user's
	// and may well name fast by hand.
	if wrote {
		sayWhenFastIsUnnamed(picks, modelsPath, stderr)
	}

	if _, code := writeStarterReporting(filepath.Join(home, mcpName), []byte(starterMCP), stdout, stderr); code != 0 {
		return code
	}

	fmt.Fprintln(stdout, "try the starter agent:")
	fmt.Fprintf(stdout, "  agentworker agent run --set 'who=[\"hello, world\"]' %s\n", agentPath)
	return 0
}

// writeStarterReporting writes one starter and says what happened, in
// the exit-code convention the command returns, and reports whether the
// file is the one it wrote or one it kept.
func writeStarterReporting(path string, body []byte, stdout, stderr io.Writer) (wrote bool, code int) {
	wrote, err := writeStarter(path, body)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return false, 1
	}
	if wrote {
		fmt.Fprintf(stdout, "wrote %s\n", path)
	} else {
		fmt.Fprintf(stdout, "kept %s (already there)\n", path)
	}
	return wrote, 0
}

// sayWhenFastIsUnnamed puts on stderr what the written file says in a
// comment: that nothing qualified for fast. The comment is for whoever
// opens the file later; this is for whoever just ran init and read the
// warning above the model they expected fast to land on, so the report
// and the choice visibly agree (agentworker-0mg).
func sayWhenFastIsUnnamed(picks []aliasPick, path string, stderr io.Writer) {
	for _, p := range picks {
		if p.alias == "fast" && p.model == "" {
			fmt.Fprintf(stderr, "%s names no model for fast: none returned valid structured output, called tools, and held back when none was needed, and a model that reaches for a tool unasked is left out rather than named, since an agent node naming fast would call it. Pull a model that does all three and run init again, or name one there by hand.\n", path)
		}
	}
}

// writeStarter creates path with body unless it already exists, reporting
// which. Create-or-fail rather than stat-then-write, so two inits racing
// cannot both decide the file is absent and one overwrite the other's.
// 0o600 and 0o700 match openHome: configuration is the user's and nobody
// else's business.
func writeStarter(path string, body []byte) (wrote bool, err error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return false, fmt.Errorf("creating %s: %w", filepath.Dir(path), err)
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		if errors.Is(err, fs.ErrExist) {
			return false, nil
		}
		return false, fmt.Errorf("writing %s: %w", path, err)
	}
	if _, err := f.Write(body); err != nil {
		f.Close()
		return false, fmt.Errorf("writing %s: %w", path, err)
	}
	if err := f.Close(); err != nil {
		return false, fmt.Errorf("writing %s: %w", path, err)
	}
	return true, nil
}

// capabilitiesFile is the on-disk cache of probe verdicts. Probe is
// models.ProbeVersion at the time of writing, and a file from another
// version is ignored whole: its verdicts answer questions the current
// probe may not ask. Models is keyed by name and each entry carries the
// digest it was measured on, so a hit needs both to match and a re-pulled
// model replaces its own stale entry rather than piling up beside it.
type capabilitiesFile struct {
	Probe  int                      `json:"probe"`
	Models map[string]models.Report `json:"models"`
}

// readCapabilities loads the cache, or an empty one when there is none or
// when what is there cannot be used. A cache that does not parse is
// reported and treated as empty rather than fatal: the cost of ignoring
// it is a re-probe, and the cost of stopping is a directory left
// half-made over a file that only exists to save time.
func readCapabilities(home string, stderr io.Writer) capabilitiesFile {
	empty := capabilitiesFile{Probe: models.ProbeVersion, Models: map[string]models.Report{}}
	path := filepath.Join(home, capabilitiesName)
	data, err := os.ReadFile(path)
	if err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			fmt.Fprintf(stderr, "reading %s: %v, so every model is probed afresh\n", path, err)
		}
		return empty
	}
	var c capabilitiesFile
	if err := json.Unmarshal(data, &c); err != nil {
		fmt.Fprintf(stderr, "%s does not parse (%v), so every model is probed afresh\n", path, err)
		return empty
	}
	if c.Probe != models.ProbeVersion || c.Models == nil {
		return empty
	}
	return c
}

func writeCapabilities(home string, c capabilitiesFile) error {
	path := filepath.Join(home, capabilitiesName)
	data, err := json.MarshalIndent(c, "", "  ")
	if err != nil {
		return fmt.Errorf("encoding %s: %w", path, err)
	}
	if err := os.WriteFile(path, append(data, '\n'), 0o600); err != nil {
		return fmt.Errorf("writing %s: %w", path, err)
	}
	return nil
}

// probeModels finds the Ollama --model-url points at, probes each model it
// lists or reuses the cached verdict for it, reports every model on
// stdout, and returns the alias picks the report supports. nil means
// nothing was probed, which is what no Ollama, or one with no models,
// comes to.
//
// Verdicts are cached by name and digest (agentworker-lo0's decision):
// probing is accurate and a registry shipped with the binary is not, but
// a 31B model takes real time to answer five requests, so the second init
// reads the answer back and only a re-pulled model, which is a different
// model under the same name, pays again.
func probeModels(ctx context.Context, o initOptions, home string, stdout, stderr io.Writer) []aliasPick {
	root := models.OllamaRoot(o.modelURL)
	detectCtx, cancel := context.WithTimeout(ctx, detectTimeout)
	listed, err := models.ListOllama(detectCtx, nil, o.modelURL)
	cancel()
	if err != nil {
		fmt.Fprintf(stdout, "no Ollama at %s (%v), so no model was probed\n", root, err)
		return nil
	}
	if len(listed) == 0 {
		fmt.Fprintf(stdout, "Ollama at %s lists no models, so none was probed: pull one (for example: ollama pull llama3.2:3b) and run init again\n", root)
		return nil
	}

	cache := readCapabilities(home, stderr)
	cachePath := filepath.Join(home, capabilitiesName)
	fmt.Fprintf(stdout, "Ollama at %s lists %d model(s); probing each with a handful of requests, verdicts cached by digest in %s\n", root, len(listed), cachePath)

	prober := &models.Prober{BaseURL: o.modelURL}
	reports := make(map[string]models.Report, len(listed))
	for _, m := range listed {
		if ctx.Err() != nil {
			fmt.Fprintf(stderr, "interrupted before probing %s\n", m.Name)
			break
		}
		if r, ok := cache.Models[m.Name]; ok && r.Digest == m.Digest {
			fmt.Fprintf(stdout, "%s (digest %s, cached from %s)\n", m.Name, shortDigest(m.Digest), r.ProbedAt.Format("2006-01-02"))
			writeReport(stdout, r)
			reports[m.Name] = r
			continue
		}
		fmt.Fprintf(stdout, "%s (digest %s, probing now)\n", m.Name, shortDigest(m.Digest))
		r, err := prober.Probe(ctx, m.Name)
		if err != nil {
			fmt.Fprintf(stderr, "could not probe %s: %v\n", m.Name, err)
			continue
		}
		r.Digest = m.Digest
		writeReport(stdout, r)
		reports[m.Name] = r
	}

	// The cache is rewritten from what was reported this time, so a model
	// Ollama no longer lists does not linger as a verdict nobody can act
	// on.
	if err := writeCapabilities(home, capabilitiesFile{Probe: models.ProbeVersion, Models: reports}); err != nil {
		fmt.Fprintln(stderr, err)
	}
	return chooseAliases(listed, reports)
}

func shortDigest(d string) string {
	d = strings.TrimPrefix(d, "sha256:")
	if len(d) > 12 {
		return d[:12]
	}
	return d
}

// writeReport renders one model's verdicts, one line per capability, and
// the warning a model that cannot hold back earns. Only what was measured
// is stated as yes or no: a capability the server refused to let the
// probe ask about says so instead. Embeddings is shown only when it was
// asked, since it is asked only of a model that does not chat.
func writeReport(w io.Writer, r models.Report) {
	writeCapability(w, "structured output", r.StructuredOutput)
	writeCapability(w, "tool calling", r.ToolCalling)
	writeCapability(w, "holds back", r.Restraint)
	if r.Embeddings.Measured {
		writeCapability(w, "embeddings", r.Embeddings)
	}
	if r.Restraint.Measured && !r.Restraint.OK {
		fmt.Fprintf(w, "  warning: %s reaches for a tool when none is needed, so agent nodes are unsafe on it: in a run, that call is a side effect nobody asked for\n", r.Model)
	}
}

func writeCapability(w io.Writer, name string, c models.Capability) {
	switch {
	case !c.Measured:
		fmt.Fprintf(w, "  %-18s not measured: %s\n", name, c.Detail)
	case c.OK:
		fmt.Fprintf(w, "  %-18s yes\n", name)
	default:
		fmt.Fprintf(w, "  %-18s no: %s\n", name, c.Detail)
	}
}

// aliasPick is one alias in the models.yaml init writes: the model it
// names, or none, and why in one line the file carries as a comment so
// the choice can be second-guessed without re-running the probe.
type aliasPick struct {
	alias string
	model string
	why   string
}

// chooseAliases turns the reports into the three aliases the shipped
// definitions use. fast and smart are both chosen from the models that
// returned valid structured output, called tools, and held back when none
// was needed: fast is the smallest of those and smart the largest. When
// no model did all three, fast is left unnamed rather than given the
// least bad, and smart falls back to the largest that returned structured
// output, said so. A model that reached for a tool when none was needed
// is out of every alias, fast and that fallback included
// (agentworker-0mg): the report has just warned that agent nodes are
// unsafe on it, and an agent node reads the same alias table a model node
// does, so an alias it can land on is a warning the chooser ignored.
// embed is a model that embeds and does not chat. A pick nobody qualifies
// for is returned with a why and no model, and is written commented out.
func chooseAliases(listed []models.OllamaModel, reports map[string]models.Report) []aliasPick {
	bySize := append([]models.OllamaModel(nil), listed...)
	sort.SliceStable(bySize, func(i, j int) bool { return bySize[i].Size < bySize[j].Size })

	var structured, agentSafe, embeds []string
	for _, m := range bySize {
		r, ok := reports[m.Name]
		if !ok {
			continue
		}
		if r.Embeddings.OK {
			embeds = append(embeds, m.Name)
		}
		if r.Restraint.Measured && !r.Restraint.OK {
			continue
		}
		if r.StructuredOutput.OK {
			structured = append(structured, m.Name)
		}
		if r.StructuredOutput.OK && r.ToolCalling.OK && r.Restraint.OK {
			agentSafe = append(agentSafe, m.Name)
		}
	}

	const allThree = "returned valid structured output, called tools, and held back when none was needed"

	fast := aliasPick{alias: "fast", why: "no model " + allThree + ", so nothing is named here"}
	if len(agentSafe) > 0 {
		fast = aliasPick{alias: "fast", model: agentSafe[0], why: "the smallest model that " + allThree}
	}

	smart := aliasPick{alias: "smart", why: "no model returned valid structured output without reaching for a tool unasked, so nothing is named here"}
	switch {
	case len(agentSafe) > 0:
		smart = aliasPick{alias: "smart", model: agentSafe[len(agentSafe)-1], why: "the largest model that " + allThree}
	case len(structured) > 0:
		smart = aliasPick{alias: "smart", model: structured[len(structured)-1], why: "the largest model that returned valid structured output and was not seen reaching for a tool unasked (none also called tools and held back, so no model here is safe for agent nodes yet)"}
	}

	embed := aliasPick{alias: "embed", why: "no model that embeds was found: pull one (for example: ollama pull nomic-embed-text) and name it here"}
	if len(embeds) > 0 {
		embed = aliasPick{alias: "embed", model: embeds[0], why: "a model that embeds and does not chat"}
	}

	return []aliasPick{fast, smart, embed}
}

// starterModels renders the models.yaml a fresh home gets. With picks it
// is the table the probe supports, each alias under the one-line reason
// it was chosen, and an alias nothing qualified for commented out with
// what would fill it. Without, it is a template that says nothing was
// probed, so the commented names are visibly examples rather than
// findings.
func starterModels(picks []aliasPick) string {
	var b strings.Builder
	b.WriteString(modelsHeader)
	if picks == nil {
		b.WriteString(`# Nothing was probed when this file was written: no Ollama was reachable.
# Uncomment and edit for the models installed here, and run
# "agentworker init" again with a model server up to see what each can do.
aliases:
  # fast: llama3.2:3b
  # smart: gemma3:27b
  # embed: nomic-embed-text
`)
		return b.String()
	}
	b.WriteString(`# "agentworker init" chose these from what its probe measured, recorded in
# capabilities.json beside this file and printed by every init. Edit
# freely.
#
# profile: local is for a model on this machine. It checks the server and
# model before a run, and lets an agent correct a small model's malformed
# calls instead of failing. Remove the line for a hosted API.
profile: local
aliases:
`)
	for _, p := range picks {
		fmt.Fprintf(&b, "  # %s\n", p.why)
		if p.model == "" {
			fmt.Fprintf(&b, "  # %s:\n", p.alias)
			continue
		}
		fmt.Fprintf(&b, "  %s: %s\n", p.alias, p.model)
	}
	return b.String()
}
