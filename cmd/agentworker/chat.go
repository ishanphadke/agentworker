package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/models"
	"github.com/ishanphadke/agentworker/internal/observability"
	"github.com/ishanphadke/agentworker/internal/tools"
)

// chatAlias is the model a chat holds its conversation with unless
// --model names another. It is the alias "agentworker init" fills with
// the largest model that returned valid structured output and called a
// tool, which is what a conversation with tools in it needs.
const chatAlias = "smart"

// chatMaxTurns bounds how many model calls one message may cost.
//
// An agent node is bounded by its token budget, which a definition
// declares. A chat has no definition to declare one, so the bound is a
// count of turns: without it a model that answers every tool result
// with another tool call spends a person's tokens until they notice.
// Generous enough that a real chain of calls finishes, small enough
// that a loop is caught in seconds.
const chatMaxTurns = 12

// chatOptions is everything "chat" takes from the command line: the
// runtime flags "agent run" takes that a conversation can use, plus
// which model to talk to.
type chatOptions struct {
	home     string
	modelURL string
	rules    string
	models   string
	model    string
}

func runChat(args []string, stdout, stderr io.Writer) int {
	var o chatOptions

	fset := flag.NewFlagSet("chat", flag.ContinueOnError)
	fset.SetOutput(stderr)
	fset.Usage = func() {
		fmt.Fprintln(stderr, "usage: agentworker chat [flags]")
		fset.PrintDefaults()
	}
	fset.StringVar(&o.home, "home", "", "directory holding the span database and the configuration (default ~/"+homeName+")")
	fset.StringVar(&o.modelURL, "model-url", "", "base URL of an OpenAI-compatible model server (default "+models.DefaultBaseURL+")")
	fset.StringVar(&o.rules, "permissions", "", "permission rules file (default <home>/"+rulesName+", when it exists)")
	fset.StringVar(&o.models, "models", "", "model configuration file mapping aliases to installed models (default <home>/"+modelsName+", when it exists)")
	fset.StringVar(&o.model, "model", chatAlias, "model or alias to talk to")
	if err := fset.Parse(args); err != nil {
		return 2
	}
	if fset.NArg() != 0 {
		fset.Usage()
		return 2
	}

	// An interrupt ends the conversation, and ends a call in flight the
	// way it ends a run: the stream stops and what was printed stays
	// printed.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	return chat(ctx, o, os.Stdin, stdout, stderr)
}

// chat is an interactive conversation with one model, over the tools
// this machine's rules allow.
//
// It is the second consumer of the streaming path and the one that has
// a person on the other end: fragments are printed as they arrive, so
// an answer appears while it is being written rather than after.
//
// It has no graph, so nothing here is a node and nothing is
// checkpointed. What it does share with every other way this binary
// reaches a model is the whole of the layer below: models.Converse
// builds the request and filters the tools through
// permissions.VisibleTools, and ToolRunner.Dispatch is the chokepoint
// every call goes through, judged by the same permissions.yaml and
// spanned into the same store. A chat is not a way round the rules.
func chat(ctx context.Context, o chatOptions, stdin io.Reader, stdout, stderr io.Writer) int {
	home, err := openHome(o.home)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}

	aliases, aliasSource, err := readModels(home, o.models)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	local, err := readProfile(aliasSource)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	model, resolved := aliases.Resolve(o.model)
	if !resolved && o.model == chatAlias {
		fmt.Fprintf(stderr, "no alias %q in %s, so this talks to a model of that name: run \"agentworker init\" to fill the aliases in, or name a model with --model\n", chatAlias, aliasSource)
	}

	rules, err := ruleSet(home, runOptions{rules: o.rules})
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}

	spans, err := observability.OpenSQLiteRecorder(filepath.Join(home, spansName))
	if err != nil {
		fmt.Fprintf(stderr, "opening the span store: %v\n", err)
		return 1
	}
	defer spans.Close()

	// The servers this machine's mcp.yaml names, so a chat reaches the
	// same tools a run does. They end with the conversation.
	mounts, err := mountMCP(ctx, home, stderr)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	defer mounts.Close()

	// The directory a chat may read from is the home rather than a
	// definition's directory, since there is no definition: a chat is
	// the user's own session over their own machine's configuration.
	//
	// Memory is left out. It is configured per run by a directory and a
	// group, it takes an exclusive lock on that directory for as long as
	// it is open, and a conversation is open for as long as the person
	// is talking, so a chat holding one would lock out every run on the
	// machine. A chat therefore offers the tools a run without
	// --memory-dir offers.
	dispatch, err := toolRunnerOver(rules, spans, nil, nil, home, false, mounts.Tools())
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}

	// A chat is one session, and a span needs one to belong to, so it
	// gets a thread id of its own and every call it makes is under it:
	// "agentworker agent spans <thread>" reads a conversation's tool
	// calls back exactly as it reads a run's.
	thread, err := newThreadID("chat")
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	ctx = engine.WithThreadID(ctx, thread)

	session := &chatSession{
		out:      stdout,
		errs:     stderr,
		model:    o.model,
		dispatch: dispatch,
		prompts:  bufio.NewScanner(stdin),
	}
	timeouts, err := models.TimeoutsFromEnv()
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	session.runner = &models.Runner{BaseURL: o.modelURL, Aliases: aliases, Local: local, Stream: session.delta, Timeouts: timeouts}

	fmt.Fprintf(stdout, "talking to %s, tools from %s, session %s\n", model, home, thread)
	fmt.Fprintf(stdout, "%s to end it\n\n", chatEnd)
	return session.converse(ctx)
}

// chatEnd is what a person types to end the conversation, beside the
// end of input itself.
const chatEnd = "/exit"

// chatSession is one conversation: what has been said, where it is
// printed, and what dispatches the calls the model asks for.
type chatSession struct {
	out      io.Writer
	errs     io.Writer
	model    string
	runner   *models.Runner
	dispatch *tools.ToolRunner
	prompts  *bufio.Scanner

	conversation []models.Message

	// printed is whether anything of the current block has reached the
	// screen, so the answer starts on a line of its own and an answer
	// that was only tool calls leaves no blank one.
	printed bool
}

// converse is the loop: a line from the person, then as many model
// calls as it takes to answer it.
func (s *chatSession) converse(ctx context.Context) int {
	for {
		fmt.Fprint(s.out, "> ")
		if !s.prompts.Scan() {
			if err := s.prompts.Err(); err != nil {
				fmt.Fprintf(s.errs, "\nreading input: %v\n", err)
				return 1
			}
			fmt.Fprintln(s.out)
			return 0
		}
		line := strings.TrimSpace(s.prompts.Text())
		switch {
		case line == "":
			continue
		case line == chatEnd:
			return 0
		}

		s.conversation = append(s.conversation, models.Message{Role: models.RoleUser, Content: line})
		if err := s.answer(ctx); err != nil {
			if ctx.Err() != nil {
				fmt.Fprintln(s.out)
				return 0
			}
			fmt.Fprintf(s.errs, "\n%v\n", err)
			if s.runner.Local != nil && modelMistake(err) {
				// A local model garbling one answer is not a reason to
				// lose the conversation.
				fmt.Fprintf(s.errs, "that was the model's mistake: ask again, or end it with %s\n", chatEnd)
				continue
			}
			return 1
		}
	}
}

// answer takes the conversation as far as the model's next turn with no
// tool calls in it, dispatching what it asks for along the way.
//
// It is Converse and the dispatch chokepoint and nothing else, which is
// the same pair internal/agents' loop is built from. What it does not
// have is that loop's token budget, which a definition declares and a
// chat has nowhere to declare, so chatMaxTurns bounds it instead.
func (s *chatSession) answer(ctx context.Context) error {
	specs := s.specs()
	for turns := 0; ; turns++ {
		if turns >= chatMaxTurns {
			return fmt.Errorf("the model asked for a tool %d times over without answering, which is a loop rather than a conversation: say something else, or end it with %s", chatMaxTurns, chatEnd)
		}

		s.printed = false
		turn, err := s.runner.Converse(ctx, s.model, s.conversation, s.dispatch.Rules, specs)
		if err != nil {
			return err
		}
		if s.printed {
			fmt.Fprintln(s.out)
		}
		s.conversation = append(s.conversation, turn.Assistant())

		if len(turn.ToolCalls) == 0 {
			// The model asked for nothing, which is how it says it has
			// finished answering.
			fmt.Fprintln(s.out)
			return nil
		}
		for _, call := range turn.ToolCalls {
			result, err := s.dispatchOne(ctx, call)
			if err != nil {
				return err
			}
			s.conversation = append(s.conversation, models.ToolResult(call, result))
		}
	}
}

// specs describes every tool in the table to the model. Which of them it
// is actually shown is Converse's to decide, through
// permissions.VisibleTools, which is the same filter a graph's tools go
// through and the reason this hands over the whole table: a bare deny
// hides a tool from the request rather than from the offer.
func (s *chatSession) specs() []models.ToolSpec {
	names := s.dispatch.Tools.Names()
	out := make([]models.ToolSpec, 0, len(names))
	for _, name := range names {
		t, ok := s.dispatch.Tools.Get(name)
		if !ok {
			continue
		}
		out = append(out, models.ToolSpec{Name: t.Name, Description: t.Description, Parameters: t.Parameters})
	}
	return out
}

// dispatchOne runs one call the model asked for and returns what the
// model is told about it.
//
// A denial is that call's result rather than the end of the
// conversation, for the reason internal/agents' settle gives: a scoped
// deny leaves the tool visible because the model is the only thing that
// can pick different arguments, and ending the conversation would give
// it no chance to.
//
// An ask is answered by the person, who is already here. That is the
// one thing a chat can do that a run cannot: a run parks and waits for
// somebody to come back to it, and a chat asks the question into the
// same terminal the conversation is in.
func (s *chatSession) dispatchOne(ctx context.Context, call models.ToolCall) (string, error) {
	fmt.Fprintf(s.out, "  %s(%s)\n", call.Name, renderArgs(call.Arguments))
	if _, known := s.dispatch.Tools.Get(call.Name); !known && s.runner.Local != nil {
		fmt.Fprintf(s.out, "  not run: there is no such tool\n")
		return fmt.Sprintf("there is no tool named %q, so nothing was run", call.Name), nil
	}

	writes, ask, err := s.dispatch.Dispatch(ctx, tools.Call{Tool: call.Name, Args: call.Arguments})
	if err != nil {
		var denied *tools.DeniedError
		if errors.As(err, &denied) {
			fmt.Fprintf(s.out, "  denied: %s\n", denied.Reason)
			return denied.Error(), nil
		}
		var invalid *tools.ArgumentError
		if s.runner.Local != nil && errors.As(err, &invalid) {
			fmt.Fprintf(s.out, "  failed: %v\n", err)
			return err.Error(), nil
		}
		return "", err
	}
	if ask != nil {
		writes, err = s.settle(ctx, call, *ask)
		if err != nil {
			var denied *tools.DeniedError
			if errors.As(err, &denied) {
				fmt.Fprintf(s.out, "  denied: %s\n", denied.Reason)
				return denied.Error(), nil
			}
			return "", err
		}
	}

	result := renderResult(writes)
	fmt.Fprintf(s.out, "  %s\n", result)
	return result, nil
}

// settle puts the ask to the person and finishes the call with their
// answer, through the same Finish an approved park goes through, so the
// span records an ask that a person answered rather than an allow
// nobody was asked about.
//
// End of input is a no. A conversation whose input has ended cannot
// answer, and running the call would be answering for them.
func (s *chatSession) settle(ctx context.Context, call models.ToolCall, ask tools.Ask) (engine.Writes, error) {
	fmt.Fprintf(s.out, "  %s(%s) matches no rule. run it? [y/N] ", ask.Tool, ask.Surface)
	asked := time.Now()
	approved := false
	if s.prompts.Scan() {
		switch strings.ToLower(strings.TrimSpace(s.prompts.Text())) {
		case "y", "yes":
			approved = true
		}
	}
	// The answer's own line ends here rather than wherever the terminal
	// happened to echo it, so what follows starts on a line of its own
	// whether the answer was typed or piped in.
	fmt.Fprintln(s.out)
	return s.dispatch.Finish(ctx, tools.Call{Tool: call.Name, Args: call.Arguments}, ask,
		observability.AskOutcome{Approved: approved, Latency: time.Since(asked)})
}

// modelMistake reports whether err is the model answering badly rather than
// the machine, the server or a tool failing.
func modelMistake(err error) bool {
	var (
		empty *models.EmptyResponseError
		call  *models.ToolCallError
	)
	return errors.As(err, &empty) || errors.As(err, &call)
}

// delta is the models.DeltaFunc the runner streams into: the answer, as
// it is written.
//
// Delta.Start opens a block, and a block is one model call. Within one
// message that is the model taking another turn after a tool result, so
// the boundary is where the printed answer is broken rather than run
// together with what came before it.
func (s *chatSession) delta(d models.Delta) {
	if d.Start && s.printed {
		fmt.Fprintln(s.out)
	}
	fmt.Fprint(s.out, d.Text)
	s.printed = true
}

// renderResult is what one call produced, as the model is told it. The
// same shape internal/agents' loop feeds back, so a tool's result reads
// the same to a model whether a graph or a person asked for it.
func renderResult(writes engine.Writes) string {
	if len(writes) == 0 {
		return "{}"
	}
	encoded, err := json.Marshal(writes)
	if err != nil {
		return fmt.Sprint(map[string]any(writes))
	}
	return string(encoded)
}

// renderArgs prints a call's arguments the way a person reads them,
// with the names in a stable order so two calls to one tool line up.
func renderArgs(args map[string]any) string {
	names := make([]string, 0, len(args))
	for name := range args {
		names = append(names, name)
	}
	sort.Strings(names)
	parts := make([]string, 0, len(names))
	for _, name := range names {
		parts = append(parts, fmt.Sprintf("%s=%v", name, args[name]))
	}
	return strings.Join(parts, ", ")
}
