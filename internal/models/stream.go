package models

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"unicode/utf8"
)

// Delta is one fragment of the assistant's output, with the boundary
// between one model call and the next.
//
// Text is all of the answer it carries. A tool call arrives fragmented
// too, as incomplete JSON that names arguments nothing has finished
// choosing yet, and handing that to a consumer would be offering a
// decision the model has not made. Calls are assembled and come back
// whole on the Turn, the same values the whole-response path yields, so
// a consumer watching a stream sees what the model said and a caller
// dispatching tools sees what it asked for.
type Delta struct {
	// Text is the fragment, as the provider sent it, except that half a
	// character at its end is held back and arrives whole at the start
	// of the next fragment. Joined, the fragments are the answer.
	Text string

	// Start marks the first fragment of one model call, so a consumer
	// can tell one call's output from the next call's.
	//
	// It is load-bearing because several calls reach one consumer with
	// nothing else between them. repair.go re-prompts within a single
	// model node, so a node whose first answer is prose and whose
	// second is the JSON the schema asked for sends both here, and the
	// first is discarded by the caller after the consumer has already
	// shown it. An agent loop's successive turns arrive the same way.
	// Without a boundary a watcher renders a rejected answer and the
	// answer that replaced it as one run of text.
	//
	// It says where a call began and not whether the call was kept:
	// which attempt survived is decided above this layer, after the
	// last fragment has been seen. A consumer that shows live output
	// can mark the block superseded when the next one starts.
	Start bool
}

// DeltaFunc receives the assistant's text as the server produces it,
// one fragment per call, in order, before the call it belongs to has
// returned.
//
// It returns nothing. A consumer is a watcher, and a watcher that has
// stopped watching is not a failed completion: the run carries on and
// the caller still gets its answer. Cancelling the request's context is
// how a caller stops a stream it no longer wants.
//
// It is called on the goroutine reading the response, so a slow consumer
// slows the read. Whoever hands one in owns that, and a consumer that
// could block belongs behind a buffered channel of its own.
type DeltaFunc func(d Delta)

// sseData is the field prefix of an SSE line carrying a payload. Every
// other field the format defines (event, id, retry) and every comment
// line are skipped: a chat completion puts its whole chunk in data and
// nothing here is driven by the rest.
const sseData = "data:"

// sseDone is the payload that ends a stream, in place of a chunk.
//
// It is required, not merely recognised. Without it a stream that was
// cut and a stream that finished look identical: both are a body that
// stopped arriving, and the partial text read so far would be returned
// as though the model had finished saying it. Every server this package
// speaks to sends it, so insisting costs nothing and buys the one thing
// a caller cannot recover on its own.
//
// A stream that carried an error chunk is the exception, and it is the
// ordinary case rather than a corner of one: a server that has failed
// says so and closes the body, because there is no answer left to
// close. See readStream.
const sseDone = "[DONE]"

// readStream reads an SSE body into the envelope a whole response would
// have decoded into, handing each text fragment to onDelta on the way.
//
// What comes back is a chatResponse and not an answer, so the reading of
// it -- whether empty content is a failure, what a refusal means, how
// tool calls decode, when usage counts -- stays in one place for both
// transports. This function's whole job is the wire format.
//
// limit bounds the body the way readCapped bounds a whole one, counted
// across the stream rather than per chunk: an endless stream is the same
// unbounded allocation an endless body is, arriving more slowly. It
// counts the bytes off the wire, which on this path are far more than
// the content they decode to, for the reason and the measurement
// DefaultMaxResponseBytes gives.
//
// A stream must end with sseDone to be an answer, and the one exception
// is a stream that carried an error chunk: that reason is what a caller
// is owed, and requiring the sentinel after it would report the missing
// sentinel in place of what the server actually said.
//
// A body that carried no data: line at all is refused as what it is
// rather than as a stream missing its sentinel. The shape that reaches
// this is a server that took stream:true and answered with the whole
// completion anyway, and it is not fixed by looking at the connection
// the other refusal points at. It stays a refusal: the caller set a
// consumer because somebody is watching, and handing back an answer
// that nobody saw arrive would leave a server that never streams
// looking like one that does.
//
// progress is called for every data: line, which is what a token is to
// the watchdog bounding the request (see Timeouts). A comment line does
// not count, so a server sending keepalives while it does nothing is
// still held to the bounds.
func readStream(body io.Reader, limit int64, onDelta DeltaFunc, progress func()) (chatResponse, error) {
	var (
		acc  streamAccumulator
		read int64
		done bool
		// Whether any line at all carried an SSE payload, and whether
		// the body opened with "{". Together they tell a stream that
		// stopped early from a body that was never a stream: see the
		// refusals below.
		sawPayload bool
		first      = true
		looksWhole bool
	)
	// The LimitReader stops a single unterminated line from being
	// buffered without bound; the counter is what turns going over into
	// this package's own error rather than a truncated last line.
	r := bufio.NewReader(io.LimitReader(body, limit+1))
	for !done {
		line, err := r.ReadString('\n')
		read += int64(len(line))
		if read > limit {
			return chatResponse{}, &ResponseLimitError{Path: chatPath, Limit: limit}
		}
		if first && line != "" {
			// A JSON document opens with "{" and an SSE line never
			// does: the format's every field name is a bare word and
			// its only other line is a comment opening with ":".
			first, looksWhole = false, strings.HasPrefix(line, "{")
		}
		if payload, ok := streamPayload(line); ok {
			sawPayload = true
			progress()
			if payload == sseDone {
				// Nothing follows it, and a server holding the
				// connection open afterwards is not waited on.
				done = true
				continue
			}
			if err := acc.add(payload, onDelta); err != nil {
				return chatResponse{}, err
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return chatResponse{}, err
		}
	}
	if !done && acc.failure == nil {
		if sawPayload {
			return chatResponse{}, errors.New("the stream ended without the " + sseDone + " that closes one, so what arrived is part of an answer rather than an answer")
		}
		// Not one line of it was a stream, so the sentinel is not what
		// is missing and naming it would send whoever reads this to
		// look at a connection that is fine.
		if looksWhole {
			return chatResponse{}, errors.New("the server answered with one whole JSON body and no SSE data: line, so it ignored the stream this request asked for rather than the stream being cut short")
		}
		return chatResponse{}, errors.New("the server answered with no SSE data: line at all, so what came back is not a stream")
	}
	// A stream that carried an error is finished whether or not it was
	// closed: the server said why it stopped, and that reason is the
	// answer to give. Insisting on the sentinel here would discard it
	// and report the missing sentinel instead, which is a worse account
	// of the same failure and not the one the whole-response path gives.
	// The envelope carries the error and content() and reply() report
	// it, which is where a failed body is read either way.
	if done {
		if err := acc.flush(onDelta); err != nil {
			return chatResponse{}, err
		}
	}
	return acc.response()
}

// streamPayload pulls the payload out of one line of an SSE body,
// reporting false for a line that carries none: a comment, a field this
// package does not read, or the blank line between events.
//
// The payload is one whole JSON document per data line, which is the
// shape every OpenAI-compatible server sends. The format also allows a
// payload split across consecutive data lines, and a server doing that
// would have each half fail to parse as JSON, which is the right
// outcome for a stream this package cannot read: an error rather than a
// silently half-read answer.
func streamPayload(line string) (string, bool) {
	line = strings.TrimRight(line, "\r\n")
	rest, ok := strings.CutPrefix(line, sseData)
	if !ok {
		return "", false
	}
	// The format allows one optional space after the colon and no more.
	return strings.TrimPrefix(rest, " "), true
}

// chatChunk is one streamed chunk: the same envelope as a whole
// response, with the message arriving as a delta and the choices array
// empty on the chunk that carries usage alone.
type chatChunk struct {
	Choices []struct {
		// Index says which of the choices asked for this one is. A
		// server sending one choice may leave it off, and zero is the
		// only choice there is, so the absent field and the first
		// choice are rightly the same value here.
		Index int `json:"index"`
		Delta struct {
			// Content stays raw JSON, for the reason
			// streamAccumulator gives.
			Content          json.RawMessage    `json:"content"`
			Refusal          string             `json:"refusal"`
			ToolCalls        []toolCallFragment `json:"tool_calls"`
			Reasoning        string             `json:"reasoning"`
			ReasoningContent string             `json:"reasoning_content"`
		} `json:"delta"`
		// FinishReason arrives once, on the choice's last chunk, and is
		// null on every chunk before it.
		FinishReason string `json:"finish_reason"`
	} `json:"choices"`
	Usage *Usage         `json:"usage"`
	Error *responseError `json:"error"`
}

// toolCallFragment is part of one tool call.
//
// Index says which call of the turn it belongs to, since a model may ask
// for several at once and their fragments interleave. It is a pointer
// because a server that sends one call and omits the field means the
// call it is already sending, and zero would be indistinguishable from
// that if the field were absent.
//
// Arguments is a string rather than a json.RawMessage because a fragment
// is a piece of text, not a document: on its own it is rarely valid
// JSON. Concatenated, the pieces are the same arguments a whole response
// carries in one go, and decodeArguments reads them from there.
type toolCallFragment struct {
	Index    *int   `json:"index"`
	ID       string `json:"id"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

// streamAccumulator assembles chunks into the one message they describe.
//
// Content is joined before it is decoded, not after. A character can be
// split across two chunks in two ways: a \u escape carrying one half of
// a surrogate pair, which is valid JSON on its own, and raw UTF-8 cut
// mid-sequence. Decoded one chunk at a time, encoding/json turns each
// half into U+FFFD with no error, and nothing is left to rejoin. So each
// chunk's content is kept as the raw body of its JSON string, the bodies
// are concatenated, and the whole is decoded once with the standard
// decoder, which pairs the surrogates and reads the UTF-8 whole. Each
// body came from a valid JSON string, so their concatenation is one, and
// the single decode cannot fail. Held by
// TestACharacterSplitAcrossChunksSurvives.
//
// The consumer cannot wait for the end, so it is handed each chunk's
// text decoded as it arrives, less a dangling half character at its end:
// a trailing high-surrogate escape or an incomplete UTF-8 sequence stays
// in pending until the next chunk completes it, or until the stream ends
// and it is decoded as the lone half it turned out to be. What the
// consumer is handed therefore joins to exactly the content.
//
// Tool call arguments need none of this. They arrive as text that is
// decoded only once all of it has arrived (see decodeArguments), and
// reasoning is never handed on, so only content is kept raw.
//
// Reasoning is assembled beside the content and never sent to a
// consumer, since it is not the answer. It is kept for what an empty
// answer can say about itself, the same as the whole-response path's
// (see EmptyResponseError). Each of the two names servers use for it is
// assembled on its own, reasoning_content into reasoningAlt, and the
// envelope carries both, so a server that sends the same thinking under
// both names is counted once, by the preference the whole-response path
// applies.
type streamAccumulator struct {
	content      bytes.Buffer
	pending      []byte
	refusal      strings.Builder
	reasoning    strings.Builder
	reasoningAlt strings.Builder
	calls        []toolCallEnvelope
	arguments    []*strings.Builder
	usage        *Usage
	failure      *responseError
	finishReason string
	sawChoice    bool
	sentDelta    bool
}

// add folds one chunk in, handing any text to onDelta.
func (a *streamAccumulator) add(payload string, onDelta DeltaFunc) error {
	var chunk chatChunk
	if err := json.Unmarshal([]byte(payload), &chunk); err != nil {
		return fmt.Errorf("decoding a stream chunk: %w", err)
	}
	if chunk.Error != nil {
		a.failure = chunk.Error
	}
	if chunk.Usage != nil {
		a.usage = chunk.Usage
	}
	if len(chunk.Choices) == 0 {
		// The usage chunk, or a keepalive. Not a choice, so a stream of
		// nothing but these still reports no choices rather than an
		// empty answer.
		return nil
	}
	// The first choice and no other, because that is the one a whole
	// response is read from. The choice says which it is, and a chunk
	// carrying another one is not part of this answer: nothing here
	// sends "n", so no caller asked for a second, and folding one in
	// would give a streamed answer text a whole one of the same body
	// does not have.
	choice := chunk.Choices[0]
	if choice.Index != 0 {
		return nil
	}
	a.sawChoice = true

	if choice.FinishReason != "" {
		a.finishReason = choice.FinishReason
	}
	delta := choice.Delta
	a.refusal.WriteString(delta.Refusal)
	a.reasoning.WriteString(delta.Reasoning)
	a.reasoningAlt.WriteString(delta.ReasoningContent)
	body, err := stringBody(delta.Content)
	if err != nil {
		return err
	}
	if len(body) > 0 {
		a.content.Write(body)
		a.pending = append(a.pending, body...)
		cut := wholeCharacters(a.pending)
		if err := a.send(a.pending[:cut], onDelta); err != nil {
			return err
		}
		a.pending = append(a.pending[:0], a.pending[cut:]...)
	}
	for _, f := range delta.ToolCalls {
		if err := a.addFragment(f); err != nil {
			return err
		}
	}
	return nil
}

// send decodes raw string body text and hands it to onDelta, sending
// nothing for text that decodes to nothing.
func (a *streamAccumulator) send(body []byte, onDelta DeltaFunc) error {
	if len(body) == 0 {
		return nil
	}
	text, err := decodeBody(body)
	if err != nil {
		return err
	}
	if text == "" {
		return nil
	}
	// One accumulator reads one call, so the first fragment it sends is
	// the first of that call and the boundary Delta.Start marks.
	onDelta(Delta{Text: text, Start: !a.sentDelta})
	a.sentDelta = true
	return nil
}

// flush hands on whatever half character was still held back once the
// stream has ended, decoded as the lone half it turned out to be, so the
// consumer has seen what the content holds.
func (a *streamAccumulator) flush(onDelta DeltaFunc) error {
	body := a.pending
	a.pending = nil
	return a.send(body, onDelta)
}

// stringBody returns the text between the quotes of a raw JSON string,
// still encoded. An absent or null content is empty. Anything else that
// is not a string is refused, as decoding it into a string always was.
func stringBody(raw json.RawMessage) ([]byte, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, nil
	}
	if len(raw) < 2 || raw[0] != '"' || raw[len(raw)-1] != '"' {
		return nil, fmt.Errorf("decoding a stream chunk: content is %s, not a string", raw)
	}
	return raw[1 : len(raw)-1], nil
}

// decodeBody decodes the body of a JSON string with the standard decoder.
func decodeBody(body []byte) (string, error) {
	quoted := make([]byte, 0, len(body)+2)
	quoted = append(quoted, '"')
	quoted = append(quoted, body...)
	quoted = append(quoted, '"')
	var s string
	if err := json.Unmarshal(quoted, &s); err != nil {
		return "", fmt.Errorf("decoding streamed content: %w", err)
	}
	return s, nil
}

// wholeCharacters is how much of a raw JSON string body can be decoded
// without cutting a character in half: all of it, less a trailing
// high-surrogate escape whose low half has not arrived, or a trailing
// UTF-8 sequence missing its last bytes.
//
// Escapes never split across chunks, because each chunk's body is a
// valid JSON string on its own, so the only escape that can be waiting
// for its partner is a whole \uD800 to \uDBFF at the very end.
func wholeCharacters(body []byte) int {
	n := len(body)
	// Raw UTF-8: find the start of the last character within the longest
	// sequence's reach and see whether all of it is here.
	for i := n - 1; i >= 0 && i >= n-utf8.UTFMax+1; i-- {
		c := body[i]
		if c < utf8.RuneSelf {
			break
		}
		if utf8.RuneStart(c) {
			if !utf8.FullRune(body[i:]) {
				return i
			}
			break
		}
	}
	if n >= 6 && isHighSurrogateEscape(body[n-6:]) && escapes(body, n-6) {
		return n - 6
	}
	return n
}

// isHighSurrogateEscape reports whether b is \uD800 to \uDBFF.
func isHighSurrogateEscape(b []byte) bool {
	if b[0] != '\\' || b[1] != 'u' {
		return false
	}
	var v rune
	for _, c := range b[2:6] {
		v <<= 4
		switch {
		case '0' <= c && c <= '9':
			v |= rune(c - '0')
		case 'a' <= c && c <= 'f':
			v |= rune(c-'a') + 10
		case 'A' <= c && c <= 'F':
			v |= rune(c-'A') + 10
		default:
			return false
		}
	}
	return 0xD800 <= v && v <= 0xDBFF
}

// escapes reports whether the backslash at body[i] starts an escape
// rather than being the second half of an escaped backslash, which is the
// case when the run of backslashes ending at i is odd in length.
func escapes(body []byte, i int) bool {
	run := 0
	for j := i; j >= 0 && body[j] == '\\'; j-- {
		run++
	}
	return run%2 == 1
}

// addFragment folds one tool call fragment into the call it belongs to.
//
// An index naming a call further along than the next one is refused. A
// stream that skipped a call is one whose calls cannot be assembled in
// the order the model asked for them, and guessing would either invent
// an empty call or silently renumber the rest; it also keeps an
// arbitrary index from sizing an allocation here.
func (a *streamAccumulator) addFragment(f toolCallFragment) error {
	// With no index the fragment belongs to the call already open, or
	// opens the first one.
	i := 0
	switch {
	case f.Index != nil:
		i = *f.Index
	case len(a.calls) > 0:
		i = len(a.calls) - 1
	}
	if i < 0 {
		return fmt.Errorf("a tool call fragment is indexed %d, and a call has no position before the first", i)
	}
	switch {
	case i == len(a.calls):
		a.calls = append(a.calls, toolCallEnvelope{})
		a.arguments = append(a.arguments, &strings.Builder{})
	case i > len(a.calls):
		return fmt.Errorf("a tool call fragment is indexed %d with %d call(s) open: the stream skipped one and what the model asked for cannot be assembled", i, len(a.calls))
	}

	// Only the arguments arrive in pieces. The id and the name are sent
	// once, with the fragment that opens a call, and every fragment
	// after it leaves them empty; taking the last non-empty one rather
	// than concatenating means a server that repeats them sends the same
	// call rather than a doubled one.
	if f.ID != "" {
		a.calls[i].ID = f.ID
	}
	if f.Function.Name != "" {
		a.calls[i].Function.Name = f.Function.Name
	}
	a.arguments[i].WriteString(f.Function.Arguments)
	return nil
}

// response renders what was assembled as the envelope a whole response
// would have decoded into.
//
// Choices stays nil when no chunk carried one, so a stream that said
// nothing reports having no choices, which is what the same answer
// arriving whole reports.
func (a *streamAccumulator) response() (chatResponse, error) {
	out := chatResponse{Usage: a.usage, Error: a.failure}
	if !a.sawChoice {
		return out, nil
	}
	content, err := decodeBody(a.content.Bytes())
	if err != nil {
		return chatResponse{}, err
	}
	for i := range a.calls {
		a.calls[i].Function.Arguments = json.RawMessage(a.arguments[i].String())
	}
	out.Choices = []chatChoice{{
		Message: chatMessage{
			Content:   content,
			Refusal:   a.refusal.String(),
			ToolCalls: a.calls,
			Reasoning: a.reasoning.String(),
		},
		FinishReason: a.finishReason,
	}}
	out.Choices[0].Message.ReasoningContent = a.reasoningAlt.String()
	return out, nil
}
