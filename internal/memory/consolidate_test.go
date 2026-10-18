package memory

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/ishanphadke/agentworker/internal/agents"
	"github.com/ishanphadke/agentworker/internal/engine"
	"github.com/ishanphadke/agentworker/internal/models"
	"github.com/ishanphadke/agentworker/internal/permissions"
)

// The three records a dream consolidates: one fact written three times by
// three runs, each with a detail the others lack, so the consolidated
// record has something to keep from each.
var overlapping = []string{
	"The vendor may terminate the agreement on thirty days written notice.",
	"Termination of the vendor contract: 30 days notice, in writing.",
	"Either side can end the vendor contract with thirty days written notice; the vendor confirmed this by email on 3 March.",
}

const consolidated = "The vendor agreement can be ended by either side on thirty (30) days written notice, which the vendor confirmed by email on 3 March."

// dreamModel is an OpenAI-compatible chat server answering scripted
// replies, so the loop's shape is what is tested rather than any model's
// judgement. No live model is reachable from a test. A reply of "" is a
// server error, which is how a draft is made to fail mid-loop.
type dreamModel struct {
	mu      sync.Mutex
	replies []string
	seen    []dreamRequest
}

// dreamRequest is one call the loop made, decoded far enough to assert
// on what the model was told.
type dreamRequest struct {
	Messages []struct {
		Role    string `json:"role"`
		Content string `json:"content"`
	} `json:"messages"`
	Tools []struct {
		Function struct {
			Name string `json:"name"`
		} `json:"function"`
	} `json:"tools"`
}

func (m *dreamModel) start(t *testing.T) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req dreamRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		m.mu.Lock()
		m.seen = append(m.seen, req)
		if len(m.replies) == 0 {
			m.mu.Unlock()
			http.Error(w, "the scripted model ran out of replies", http.StatusInternalServerError)
			return
		}
		reply := m.replies[0]
		m.replies = m.replies[1:]
		m.mu.Unlock()
		if reply == "" {
			http.Error(w, "the model server fell over", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, reply)
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

func (m *dreamModel) requests() []dreamRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]dreamRequest(nil), m.seen...)
}

// calls is a reply naming tool calls, each as name and its JSON
// arguments, with a token cost the budget can count.
func calls(pairs ...string) string {
	var b strings.Builder
	for i := 0; i+1 < len(pairs); i += 2 {
		if i > 0 {
			b.WriteString(",")
		}
		fmt.Fprintf(&b, `{"id":"call_%d","type":"function","function":{"name":%q,"arguments":%q}}`, i/2, pairs[i], pairs[i+1])
	}
	return fmt.Sprintf(`{"choices":[{"message":{"content":"","tool_calls":[%s]}}],"usage":{"prompt_tokens":90,"completion_tokens":10,"total_tokens":100}}`, b.String())
}

// done is a reply with no tool calls, the model saying it is finished.
func done() string {
	return `{"choices":[{"message":{"content":"Nothing left to consolidate."}}],"usage":{"prompt_tokens":90,"completion_tokens":10,"total_tokens":100}}`
}

// keywordSearch adapts the store's own keyword search to what read_memory
// consumes, so the loop's searches run against the real index.
type keywordSearch struct{ s *Store }

func (k keywordSearch) Search(ctx context.Context, group, query string, limit int) ([]Record, error) {
	hits, err := k.s.SearchKeyword(ctx, group, query, limit)
	if err != nil {
		return nil, err
	}
	out := make([]Record, len(hits))
	for i, h := range hits {
		out[i] = h.Record
	}
	return out, nil
}

// seedOverlap writes the three overlapping records into group through an
// ordinary run and merges it, the way three earlier runs would have left
// them, and returns their ids.
func seedOverlap(t *testing.T, s *Store, group string) []string {
	t.Helper()
	ctx := context.Background()
	run := testRun(t, s, group, "earlier-run")
	ids := make([]string, len(overlapping))
	for i, content := range overlapping {
		id, _, err := s.PutRecord(ctx, run, Origin{Thread: "earlier-run", Seq: i}, content)
		if err != nil {
			t.Fatalf("seeding record %d: %v", i, err)
		}
		ids[i] = id
	}
	if err := s.Merge(ctx, run); err != nil {
		t.Fatalf("merging the seed run: %v", err)
	}
	return ids
}

// dreamExecutor puts the pass behind a real agent runner over the real
// memory tools and a real dispatch chokepoint, pointed at the scripted
// model, and starts a thread for it.
func dreamExecutor(t *testing.T, s *Store, group, url string, rules permissions.RuleSet, rec *toolSpyRecorder) (*engine.Executor, *engine.Graph) {
	t.Helper()
	g, err := Dreaming(group)
	if err != nil {
		t.Fatalf("Dreaming(%s): %v", group, err)
	}
	loop, err := agents.NewRunner(&models.Runner{BaseURL: url}, memToolRunner(t, s, keywordSearch{s}, rules, rec))
	if err != nil {
		t.Fatalf("agents.NewRunner: %v", err)
	}
	return &engine.Executor{
		Graph:        g,
		Runner:       engine.NewRegistry().Register(engine.KindAgent, loop),
		Checkpointer: engine.NewMemoryCheckpointer(),
	}, g
}

func liveContents(t *testing.T, s *Store, ref string) []string {
	t.Helper()
	recs, err := s.Records(context.Background(), ref)
	if err != nil {
		t.Fatalf("Records(%s): %v", ref, err)
	}
	out := make([]string, len(recs))
	for i, r := range recs {
		out[i] = r.Content
	}
	return out
}

// liveContentsAsOf reads the live records ref held at commit, through
// Dolt's own AS OF and independently of the code under test, the way
// headOf reads a head.
func liveContentsAsOf(t *testing.T, s *Store, ref, commit string) []string {
	t.Helper()
	ctx := context.Background()
	conn, err := s.db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := useBranch(ctx, conn, ref); err != nil {
		t.Fatal(err)
	}
	out, err := queryStrings(ctx, conn,
		"SELECT content FROM records AS OF '"+commit+"' WHERE superseded_by IS NULL ORDER BY created_at, id")
	if err != nil {
		t.Fatalf("reading %s as of %s: %v", ref, commit, err)
	}
	return out
}

// The pass is a graph built in Go, and it holds to the same rules a
// definition on disk does: it validates, it names exactly the memory
// tools, it keeps their results out of state, and its prompt
// names the group so the calls it asks for land there. A group the store
// would refuse is refused here, before anything is built.
func TestDreamingGraphValidates(t *testing.T) {
	g, err := Dreaming("notes")
	if err != nil {
		t.Fatalf("Dreaming: %v", err)
	}
	if err := engine.Validate(g); err != nil {
		t.Fatalf("the pass does not validate: %v", err)
	}
	if g.Name != DreamingGraphName {
		t.Errorf("graph name = %q, want %q", g.Name, DreamingGraphName)
	}
	n, ok := g.Node(g.Entry)
	if !ok || n.Kind != engine.KindAgent || n.Agent == nil {
		t.Fatalf("entry %q is not an agent node: %+v", g.Entry, n)
	}
	if got, want := strings.Join(n.Agent.Tools, ","), "load_memory,read_memory,update_memory"; got != want {
		t.Errorf("tools = %s, want %s", got, want)
	}
	if n.Agent.Budget.Tokens != DreamingBudget || n.Agent.Model != DreamingModel {
		t.Errorf("agent = model %q budget %d, want %q and %d", n.Agent.Model, n.Agent.Budget.Tokens, DreamingModel, DreamingBudget)
	}
	// One attempt: a retry would replay the loop on a branch already
	// holding the first attempt's commits, and superseding a record the
	// first attempt superseded fails at the store.
	if n.Retry != (engine.RetryPolicy{PerEntry: 1, MaxEntries: 1}) {
		t.Errorf("retry = %+v, want one attempt per run", n.Retry)
	}
	if !strings.Contains(n.Agent.Prompt, `"notes"`) {
		t.Errorf("the prompt does not name the group:\n%s", n.Agent.Prompt)
	}
	// The pass's product is the commits on its branch. A record body
	// read_memory returned has no business in the checkpoint.
	if len(g.Channels) != 0 || len(n.Agent.Outputs) != 0 {
		t.Errorf("channels = %v, outputs = %v, want neither: no tool result of the pass is state", g.Channels, n.Agent.Outputs)
	}
	if _, err := Dreaming("runs"); err == nil {
		t.Error("Dreaming accepted a reserved group name")
	}
	if _, err := Dreaming(""); err == nil {
		t.Error("Dreaming accepted an empty group")
	}
}

// The acceptance criterion at the package level. A group holding three
// overlapping records is dreamed over by the real agent loop, whose
// model, scripted here, loads the group, searches it, and writes one
// consolidated record superseding the three. Every call goes through the
// dispatch chokepoint and leaves a span. Until the run branch merges the
// group is untouched, which is the draft; the merge is the commit, and
// afterwards the group holds one live record, each original is still
// readable through GetRecord with the edge to its replacement, and the
// group as it stood before the dream still answers with the three, since
// nothing was deleted.
func TestDreamingConsolidatesOverlappingRecords(t *testing.T) {
	ctx := context.Background()
	const group, thread = "notes", "dreaming-1"
	s, _ := testStore(t)
	ids := seedOverlap(t, s, group)
	before := headOf(t, s, group)

	supersedes, _ := json.Marshal(ids)
	write, _ := json.Marshal(map[string]any{"group": group, "tier": "record", "content": consolidated, "supersedes": ids})
	model := &dreamModel{replies: []string{
		calls("load_memory", `{"group":"notes"}`),
		calls("read_memory", `{"group":"notes","query":"vendor"}`),
		calls("update_memory", string(write)),
		done(),
	}}
	rec := &toolSpyRecorder{}
	e, _ := dreamExecutor(t, s, group, model.start(t), mustDefaultRules(t, group), rec)
	if _, err := e.Start(ctx, thread, nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	final, err := e.Run(ctx, thread)
	if err != nil {
		t.Fatalf("the dream failed: %v", err)
	}
	if final.Status != engine.StatusSucceeded {
		t.Fatalf("status = %v, want succeeded", final.Status)
	}

	// What the model was told: the search result carried the records it
	// then superseded, ids included, so the supersedes list it wrote came
	// from data the chokepoint handed it rather than from anywhere else.
	reqs := model.requests()
	if len(reqs) != 4 {
		t.Fatalf("the model was called %d times, want 4", len(reqs))
	}
	if got := len(reqs[0].Tools); got != 3 {
		t.Errorf("the model was offered %d tools, want the three memory tools", got)
	}
	last := reqs[2].Messages[len(reqs[2].Messages)-1]
	for _, id := range ids {
		if last.Role != "tool" || !strings.Contains(last.Content, id) {
			t.Errorf("the read_memory result the model saw does not carry record %s:\n%s", id, last.Content)
		}
	}
	if !strings.Contains(string(supersedes), ids[0]) {
		t.Fatal("test setup: the supersedes list does not name the seeded ids")
	}

	// The draft: on the run branch and nowhere else.
	if got := liveContents(t, s, group); len(got) != 3 {
		t.Errorf("before the merge the group holds %d live records, want the 3 originals untouched: %v", len(got), got)
	}
	runs, err := s.RunsForThread(ctx, thread)
	if err != nil || len(runs) != 1 {
		t.Fatalf("RunsForThread = %v, %v; want the dream's one branch", runs, err)
	}
	if got := liveContents(t, s, runs[0].Branch); len(got) != 1 || got[0] != consolidated {
		t.Errorf("the run branch holds %v, want only the consolidated record", got)
	}

	// The commit: what the composition root does when the run succeeds.
	if err := s.Merge(ctx, runs[0]); err != nil {
		t.Fatalf("Merge: %v", err)
	}
	if got := liveContents(t, s, group); len(got) != 1 || got[0] != consolidated {
		t.Fatalf("after the merge the group holds %v, want only the consolidated record", got)
	}
	// The receipt is read where the model read it, since no tool result
	// of the pass is state.
	var receipt map[string]map[string]any
	if last := reqs[3].Messages[len(reqs[3].Messages)-1]; last.Role != "tool" || json.Unmarshal([]byte(last.Content), &receipt) != nil {
		t.Fatalf("the last message the model saw is not the update_memory result: %+v", last)
	}
	newID, _ := receipt[ChannelWrite]["id"].(string)
	if newID == "" {
		t.Fatalf("the write receipt names no record: %v", receipt)
	}
	for _, id := range ids {
		r, err := s.GetRecord(ctx, group, id)
		if err != nil {
			t.Fatalf("original %s is no longer readable on the group: %v", id, err)
		}
		if r.SupersededBy != newID {
			t.Errorf("original %s is superseded by %q, want the consolidated record %s", id, r.SupersededBy, newID)
		}
	}
	// AS OF before: the group at the commit the dream forked from still
	// answers with the three, since supersession edited rows on a later
	// commit and deleted none.
	if got := liveContentsAsOf(t, s, group, before); len(got) != 3 || got[0] != overlapping[0] || got[2] != overlapping[2] {
		t.Errorf("the group as of %s holds %v, want the three originals", before, got)
	}

	spans := rec.spans
	if len(spans) != 3 {
		t.Fatalf("recorded %d spans, want one per tool call: %+v", len(spans), spans)
	}
	for i, want := range []struct{ tool, surface string }{
		{"load_memory", group}, {"read_memory", "vendor"}, {"update_memory", group + "/record"},
	} {
		sp := spans[i]
		if sp.SessionID != thread || sp.Tool != want.tool || sp.Surface != want.surface || sp.Verdict != permissions.VerdictAllow {
			t.Errorf("span %d = %s %s(%s) %v, want thread %s %s(%s) allow", i, sp.SessionID, sp.Tool, sp.Surface, sp.Verdict, thread, want.tool, want.surface)
		}
	}
}

// A draft that fails mid-loop leaves the group untouched. The model
// writes its consolidated record and then the server falls over, so the
// node fails with that write already committed on the run branch. The
// group has not moved, which is the whole point of drafting on a branch,
// and once the composition root discards the branch, as it does for
// every failed run, nothing of the dream remains anywhere.
func TestDreamingFailedDraftLeavesTheGroupUntouched(t *testing.T) {
	ctx := context.Background()
	const group, thread = "notes", "dreaming-2"
	s, _ := testStore(t)
	ids := seedOverlap(t, s, group)

	write, _ := json.Marshal(map[string]any{"group": group, "tier": "record", "content": consolidated, "supersedes": ids})
	model := &dreamModel{replies: []string{
		calls("update_memory", string(write)),
		"",
	}}
	e, _ := dreamExecutor(t, s, group, model.start(t), mustDefaultRules(t, group), &toolSpyRecorder{})
	if _, err := e.Start(ctx, thread, nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if _, err := e.Run(ctx, thread); err == nil {
		t.Fatal("the run succeeded, want the model server's failure to fail it")
	}

	if got := liveContents(t, s, group); len(got) != 3 {
		t.Errorf("the group holds %d live records after the failed draft, want the 3 originals: %v", len(got), got)
	}
	for _, id := range ids {
		if r, err := s.GetRecord(ctx, group, id); err != nil || r.SupersededBy != "" {
			t.Errorf("original %s on the group = %+v, %v; want it live", id, r, err)
		}
	}
	runs, err := s.RunsForThread(ctx, thread)
	if err != nil || len(runs) != 1 {
		t.Fatalf("RunsForThread = %v, %v; want the failed dream's branch, still holding its draft", runs, err)
	}
	if got := liveContents(t, s, runs[0].Branch); len(got) != 1 {
		t.Errorf("the run branch holds %v, want the one draft the model wrote before the failure", got)
	}
	if err := s.Discard(ctx, runs[0]); err != nil {
		t.Fatalf("Discard: %v", err)
	}
	if runs, _ := s.RunsForThread(ctx, thread); len(runs) != 0 {
		t.Errorf("the branch survived its discard: %v", runs)
	}
	if got := liveContents(t, s, group); len(got) != 3 {
		t.Errorf("the group holds %d live records after the discard, want 3: %v", len(got), got)
	}
}

// The hazard the pass is shaped around. The read tools serve the group
// branch and update_memory writes the run branch, so a search made after
// a write answers with the records that write just superseded still
// live, and naming one of them again fails at the store. The pass keeps
// out of that by reading before it writes and never after, which the
// prompt says and this pins, and by naming the spent ids on the write
// receipt, which is the only thing in the loop that can say what it has
// already superseded.
func TestDreamingReadsBeforeItWritesBecauseAReadCannotSeeTheWrite(t *testing.T) {
	ctx := context.Background()
	s, _ := testStore(t)
	if err := s.CreateGroup(ctx, "notes"); err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}
	ids := seedOverlap(t, s, "notes")

	write, _ := json.Marshal(map[string]any{
		"group": "notes", "tier": "record", "content": consolidated, "supersedes": []string{ids[0], ids[1]},
	})
	model := &dreamModel{replies: []string{
		calls("update_memory", string(write)),
		calls("read_memory", `{"group":"notes","query":"vendor"}`),
		done(),
	}}
	e, _ := dreamExecutor(t, s, "notes", model.start(t), mustDefaultRules(t, "notes"), &toolSpyRecorder{})
	if _, err := e.Start(ctx, "dreaming-1", nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	final, err := e.Run(ctx, "dreaming-1")
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if final.Status != engine.StatusSucceeded {
		t.Fatalf("status = %v, want succeeded", final.Status)
	}

	// The search that followed the write answered with both superseded
	// records still live, because it read the group and the write is on
	// the run branch. That is the contract, not a defect, and it is why
	// the prompt forbids the call.
	results := toolResults(t, model.requests(), "read_memory")
	if len(results) != 1 {
		t.Fatalf("the loop was handed %d read results, want the one its second call made", len(results))
	}
	for i, id := range []string{ids[0], ids[1]} {
		if !strings.Contains(results[0], id) {
			t.Errorf("the read after the write did not return superseded record %d (%s) as live, so this test no longer covers the hazard:\n%s", i, id, results[0])
		}
	}

	// The receipt is what the loop has instead. It names both ids, so a
	// loop that keeps to its own results cannot name either again.
	receipts := toolResults(t, model.requests(), "update_memory")
	if len(receipts) != 1 {
		t.Fatalf("the loop was handed %d write receipts, want one", len(receipts))
	}
	for i, id := range []string{ids[0], ids[1]} {
		if !strings.Contains(receipts[0], id) {
			t.Errorf("the write receipt does not name spent id %d (%s):\n%s", i, id, receipts[0])
		}
	}
	if strings.Contains(receipts[0], ids[2]) {
		t.Errorf("the write receipt names %s, which the call did not supersede:\n%s", ids[2], receipts[0])
	}
}

// The prompt is the whole of what the loop is told, so the ordering the
// pass depends on has to be in it: read everything first, write, stop.
// The instruction to search again while the searches keep turning up
// overlap is what agentworker-vlk's review found the pass talking itself
// into an error with, and it is gone.
func TestDreamingPromptAsksForOnePassOfReadsThenWrites(t *testing.T) {
	g, err := Dreaming("notes")
	if err != nil {
		t.Fatalf("Dreaming: %v", err)
	}
	prompt, _ := g.Node(g.Entry)
	text := prompt.Agent.Prompt
	for _, want := range []string{
		"Do not call read_memory again once you have called update_memory",
		"Superseding the same record twice is an error",
		"lists the ids that call superseded",
		// The loop reaches records by search and nothing else, so it
		// has to be told what search matches, when to give up, and not
		// to write a record about having given up. Three live models
		// searched "*", "all records" and "everything", then wrote a
		// record saying they had found nothing.
		"It matches words inside a record",
		"three searches in a row come back empty",
		"Never write a record about this pass",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("the prompt does not say %q:\n%s", want, text)
		}
	}
	if strings.Contains(text, "Search again") {
		t.Errorf("the prompt still tells the loop to search again after writing:\n%s", text)
	}
	read, write := strings.Index(text, "2. Call read_memory"), strings.Index(text, "3. Then, for each set of records")
	if read < 0 || write < 0 || read > write {
		t.Errorf("the prompt does not ask for its reads before its writes:\n%s", text)
	}
}

// toolResults collects what the loop was handed back for each call to
// tool, out of the last request the model server saw: a tool result
// follows the assistant turn that named the call, and the last request
// carries every one of them.
func toolResults(t *testing.T, reqs []dreamRequest, tool string) []string {
	t.Helper()
	if len(reqs) == 0 {
		t.Fatal("the model was never called")
	}
	msgs := reqs[len(reqs)-1].Messages
	var out []string
	for _, m := range msgs {
		if m.Role != "tool" {
			continue
		}
		// Each tool's result carries its own channel's vocabulary, which
		// is what tells them apart here: a write receipt names a commit
		// and a read result names the results channel.
		switch tool {
		case "update_memory":
			if strings.Contains(m.Content, `"commit"`) {
				out = append(out, m.Content)
			}
		case "read_memory":
			if strings.Contains(m.Content, ChannelResults) {
				out = append(out, m.Content)
			}
		default:
			out = append(out, m.Content)
		}
	}
	return out
}

// What a rule set has to allow for the pass to run unattended is the
// pass's to say, since a surface is built by the tool that owns it. The
// bundled own-group rules allow all three. The engine's own default,
// which is to ask, allows none, and a composition root refuses a dream
// there rather than letting it park where nobody can answer it.
func TestDreamingCallsAreWhatTheBundledRulesAllow(t *testing.T) {
	calls, err := DreamingCalls("notes")
	if err != nil {
		t.Fatalf("DreamingCalls: %v", err)
	}
	want := []permissions.ToolCall{
		{Tool: toolLoadMemory, Surface: "notes"},
		{Tool: toolReadMemory},
		{Tool: toolUpdateMemory, Surface: "notes/record"},
	}
	if !reflect.DeepEqual(calls, want) {
		t.Fatalf("DreamingCalls = %+v, want %+v", calls, want)
	}

	bundled := mustDefaultRules(t, "notes")
	for _, call := range calls {
		if got := permissions.Evaluate(bundled, call).Verdict; got != permissions.VerdictAllow {
			t.Errorf("the bundled rules answer %s(%s) with %v, want allow: an unattended pass cannot be asked", call.Tool, call.Surface, got)
		}
		if got := permissions.Evaluate(permissions.RuleSet{}, call).Verdict; got != permissions.VerdictAsk {
			t.Errorf("with no rules at all %s(%s) answers %v, want ask", call.Tool, call.Surface, got)
		}
	}

	// Every tool the graph declares has a call here, or a rule could
	// stop the pass on one nothing checked.
	g, err := Dreaming("notes")
	if err != nil {
		t.Fatalf("Dreaming: %v", err)
	}
	node, _ := g.Node(g.Entry)
	if len(calls) != len(node.Agent.Tools) {
		t.Errorf("the pass declares %v and DreamingCalls covers %d of them", node.Agent.Tools, len(calls))
	}

	if _, err := DreamingCalls("runs"); err == nil {
		t.Error("DreamingCalls accepted a reserved group name")
	}
}
