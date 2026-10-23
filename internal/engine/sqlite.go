package engine

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/ishanphadke/agentworker/internal/sqlitestore"
)

// SQLiteCheckpointer stores checkpoints in one SQLite file, which is the
// local-first default. It is the durable counterpart to
// MemoryCheckpointer, and the two are held to the same behaviour by a
// shared conformance suite.
//
// Channel values are stored content-addressed rather than inline with each
// checkpoint. A step that touches one channel writes one new value, and
// every channel it left alone still points at the value already there.
// Without that, checkpointing every agent step would rewrite the whole of
// state each time, and the file would grow with the square of a run's
// length rather than its size.
//
// Note what this does not fix. A channel that grows on every step, such as
// an append-only message list, has a different value at every version, so
// each one is stored in full. Bounding that needs delta storage for append
// channels, which the design defers until storage becomes a real
// complaint. Retention already prunes the common case.
type SQLiteCheckpointer struct {
	db *sql.DB
}

var _ Checkpointer = (*SQLiteCheckpointer)(nil)

// OpenSQLite opens or creates a checkpoint store at path. Pass ":memory:"
// for a throwaway store. The connection settings, including the one
// connection Save's sequence assignment depends on, come from
// sqlitestore.Open and are explained there.
func OpenSQLite(path string) (*SQLiteCheckpointer, error) {
	db, err := sqlitestore.Open(path)
	if err != nil {
		return nil, err
	}

	if _, err := db.Exec(schemaSQL); err != nil {
		db.Close()
		return nil, fmt.Errorf("creating schema: %w", err)
	}
	if err := sqlitestore.MigrateColumns(db, "checkpoints", addedColumns); err != nil {
		db.Close()
		return nil, fmt.Errorf("migrating schema: %w", err)
	}
	return &SQLiteCheckpointer{db: db}, nil
}

// Close releases the underlying database.
func (s *SQLiteCheckpointer) Close() error { return s.db.Close() }

// addedColumns are the columns join support introduced, so a database
// written before it still opens.
//
// answer defaults to the JSON literal null rather than {}, since it stores
// a *Answer: {} would decode into a non-nil, zero-valued Answer instead of
// leaving the field unset.
//
// park_payload defaults to the empty string for the same reason one step
// further along. It holds a Runner's opaque JSON verbatim rather than an
// encoding of it, and even null is content: unmarshalling it yields a
// json.RawMessage holding the four bytes "null", which is not the absent
// payload a checkpoint that never parked has.
//
// park_surface is plain text, and a checkpoint written before it existed
// simply has none to show.
//
// graph_name and fingerprint are plain text too. A checkpoint written
// before they existed reads back with neither, and an empty fingerprint
// means unknown rather than changed, so nothing parked before the column
// is refused for want of it.
//
// entries defaults to {} like settled and fired. A checkpoint written
// before it existed names no entry in progress, so a node continuing from
// it starts a new one, which is what such a run always recorded.
//
// error is plain text too. A failed checkpoint written before it existed
// reads back with no error, which is what such a row always recorded.
//
// failures defaults to {} like entries. A checkpoint written before it
// existed records no failure, so a retry resuming from one is told no
// previous attempt, which is all such a row can say.
var addedColumns = []sqlitestore.Column{
	{Name: "settled", Decl: "TEXT NOT NULL DEFAULT '{}'"},
	{Name: "fired", Decl: "TEXT NOT NULL DEFAULT '{}'"},
	{Name: "abandoned", Decl: "TEXT NOT NULL DEFAULT '{}'"},
	{Name: "answer", Decl: "TEXT NOT NULL DEFAULT 'null'"},
	{Name: "park_payload", Decl: "TEXT NOT NULL DEFAULT ''"},
	{Name: "park_surface", Decl: "TEXT NOT NULL DEFAULT ''"},
	{Name: "graph_name", Decl: "TEXT NOT NULL DEFAULT ''"},
	{Name: "fingerprint", Decl: "TEXT NOT NULL DEFAULT ''"},
	{Name: "error", Decl: "TEXT NOT NULL DEFAULT ''"},
	{Name: "entries", Decl: "TEXT NOT NULL DEFAULT '{}'"},
	{Name: "failures", Decl: "TEXT NOT NULL DEFAULT '{}'"},
}

const schemaSQL = `
CREATE TABLE IF NOT EXISTS checkpoints (
	thread_id  TEXT    NOT NULL,
	seq        INTEGER NOT NULL,
	node       TEXT    NOT NULL DEFAULT '',
	depth      INTEGER NOT NULL DEFAULT 0,
	status     INTEGER NOT NULL,
	next       TEXT    NOT NULL DEFAULT '[]',
	attempts   TEXT    NOT NULL DEFAULT '{}',
	settled    TEXT    NOT NULL DEFAULT '{}',
	fired      TEXT    NOT NULL DEFAULT '{}',
	abandoned  TEXT    NOT NULL DEFAULT '{}',
	answer     TEXT    NOT NULL DEFAULT 'null',
	park_payload TEXT NOT NULL DEFAULT '',
	park_surface TEXT NOT NULL DEFAULT '',
	graph_name TEXT NOT NULL DEFAULT '',
	fingerprint TEXT NOT NULL DEFAULT '',
	error      TEXT    NOT NULL DEFAULT '',
	entries    TEXT    NOT NULL DEFAULT '{}',
	failures   TEXT    NOT NULL DEFAULT '{}',
	created_at INTEGER NOT NULL,
	PRIMARY KEY (thread_id, seq)
);

-- Values are keyed by the hash of their contents, so a channel that did
-- not change between steps is stored once and referenced twice.
CREATE TABLE IF NOT EXISTS channel_values (
	hash  TEXT PRIMARY KEY,
	value BLOB NOT NULL
);

CREATE TABLE IF NOT EXISTS checkpoint_channels (
	thread_id TEXT NOT NULL,
	seq       INTEGER NOT NULL,
	channel   TEXT NOT NULL,
	hash      TEXT NOT NULL REFERENCES channel_values(hash),
	PRIMARY KEY (thread_id, seq, channel)
);

CREATE INDEX IF NOT EXISTS checkpoint_channels_hash ON checkpoint_channels(hash);
`

func (s *SQLiteCheckpointer) Save(ctx context.Context, c *Checkpoint) (*Checkpoint, error) {
	if c.ThreadID == "" {
		return nil, errors.New("checkpoint has no thread id")
	}

	stored := c.Clone()
	if stored.CreatedAt.IsZero() {
		stored.CreatedAt = nowFunc()
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	// The store assigns the sequence number inside the transaction, so two
	// writers on one thread cannot land on the same one.
	var next sql.NullInt64
	if err := tx.QueryRowContext(ctx,
		`SELECT MAX(seq) FROM checkpoints WHERE thread_id = ?`, stored.ThreadID).Scan(&next); err != nil {
		return nil, err
	}
	stored.Seq = 0
	if next.Valid {
		stored.Seq = int(next.Int64) + 1
	}

	nextJSON, err := json.Marshal(stored.Next)
	if err != nil {
		return nil, err
	}
	attemptsJSON, err := json.Marshal(stored.Attempts)
	if err != nil {
		return nil, err
	}
	settledJSON, err := json.Marshal(stored.Settled)
	if err != nil {
		return nil, err
	}
	firedJSON, err := json.Marshal(stored.Fired)
	if err != nil {
		return nil, err
	}
	abandonedJSON, err := json.Marshal(stored.Abandoned)
	if err != nil {
		return nil, err
	}
	entriesJSON, err := json.Marshal(stored.Entries)
	if err != nil {
		return nil, err
	}
	failuresJSON, err := json.Marshal(stored.Failures)
	if err != nil {
		return nil, err
	}
	answerJSON, err := json.Marshal(stored.Answer)
	if err != nil {
		return nil, err
	}

	// The payload is already JSON the Runner wrote, so it is stored as it
	// stands. Encoding it again would leave the load side unable to tell a
	// checkpoint that never parked from one whose Runner parked with no
	// payload at all.
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO checkpoints (thread_id, seq, node, depth, status, next, attempts, settled, fired, abandoned, answer, park_payload, park_surface, graph_name, fingerprint, error, entries, failures, created_at)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		stored.ThreadID, stored.Seq, stored.Node, stored.Depth, int(stored.Status),
		string(nextJSON), string(attemptsJSON), string(settledJSON), string(firedJSON), string(abandonedJSON),
		string(answerJSON), string(stored.ParkPayload), stored.ParkSurface, stored.GraphName, stored.Fingerprint, stored.Error, string(entriesJSON), string(failuresJSON), stored.CreatedAt.UnixNano()); err != nil {
		return nil, err
	}

	if stored.State != nil {
		for name, value := range stored.State.values {
			encoded, err := json.Marshal(value)
			if err != nil {
				return nil, fmt.Errorf("encoding channel %q: %w", name, err)
			}
			sum := sha256.Sum256(encoded)
			hash := hex.EncodeToString(sum[:])

			// An unchanged channel already has its value here, so this
			// write is a no-op and costs nothing.
			if _, err := tx.ExecContext(ctx,
				`INSERT OR IGNORE INTO channel_values (hash, value) VALUES (?, ?)`, hash, encoded); err != nil {
				return nil, err
			}
			if _, err := tx.ExecContext(ctx,
				`INSERT INTO checkpoint_channels (thread_id, seq, channel, hash) VALUES (?, ?, ?, ?)`,
				stored.ThreadID, stored.Seq, name, hash); err != nil {
				return nil, err
			}
		}
	}

	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return stored.Clone(), nil
}

func (s *SQLiteCheckpointer) Latest(ctx context.Context, threadID string) (*Checkpoint, error) {
	// MAX over no rows yields one row holding NULL, so an unknown thread is
	// an invalid scan rather than an absent one. Reading it as a nullable
	// keeps that case apart from a cancelled context or a failing database,
	// which must not be reported as an unknown thread: the executor treats
	// ErrNoCheckpoint as permission to start the thread over, and doing that
	// on a thread with history buries it under a fresh checkpoint.
	var seq sql.NullInt64
	if err := s.db.QueryRowContext(ctx,
		`SELECT MAX(seq) FROM checkpoints WHERE thread_id = ?`, threadID).Scan(&seq); err != nil {
		return nil, err
	}
	if !seq.Valid {
		return nil, fmt.Errorf("%w: %q", ErrNoCheckpoint, threadID)
	}
	return s.Get(ctx, threadID, int(seq.Int64))
}

func (s *SQLiteCheckpointer) Get(ctx context.Context, threadID string, seq int) (*Checkpoint, error) {
	row := s.db.QueryRowContext(ctx,
		`SELECT node, depth, status, next, attempts, settled, fired, abandoned, answer, park_payload, park_surface, graph_name, fingerprint, error, entries, failures, created_at
		 FROM checkpoints WHERE thread_id = ? AND seq = ?`, threadID, seq)

	c, err := scanCheckpoint(row, threadID, seq)
	if err != nil {
		return nil, err
	}
	if err := s.loadState(ctx, c); err != nil {
		return nil, err
	}
	return c, nil
}

func (s *SQLiteCheckpointer) List(ctx context.Context, threadID string) ([]*Checkpoint, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT seq, node, depth, status, next, attempts, settled, fired, abandoned, answer, park_payload, park_surface, graph_name, fingerprint, error, entries, failures, created_at
		 FROM checkpoints WHERE thread_id = ? ORDER BY seq`, threadID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []*Checkpoint
	for rows.Next() {
		var (
			c                                                                 Checkpoint
			nextJSON, attemptsJSON, settledJSON, firedJSON, abanJSON, ansJSON string
			payload, entriesJSON, failuresJSON                                string
			createdAt                                                         int64
			status                                                            int
		)
		if err := rows.Scan(&c.Seq, &c.Node, &c.Depth, &status, &nextJSON, &attemptsJSON, &settledJSON, &firedJSON, &abanJSON, &ansJSON, &payload, &c.ParkSurface, &c.GraphName, &c.Fingerprint, &c.Error, &entriesJSON, &failuresJSON, &createdAt); err != nil {
			return nil, err
		}
		c.ThreadID = threadID
		c.Status = RunStatus(status)
		c.CreatedAt = timeFromUnixNano(createdAt)
		c.ParkPayload = payloadFromText(payload)
		if err := decodeInto(nextJSON, &c.Next); err != nil {
			return nil, err
		}
		if err := decodeInto(attemptsJSON, &c.Attempts); err != nil {
			return nil, err
		}
		if err := decodeInto(settledJSON, &c.Settled); err != nil {
			return nil, err
		}
		if err := decodeInto(firedJSON, &c.Fired); err != nil {
			return nil, err
		}
		if err := decodeInto(abanJSON, &c.Abandoned); err != nil {
			return nil, err
		}
		if err := decodeInto(entriesJSON, &c.Entries); err != nil {
			return nil, err
		}
		if err := decodeInto(failuresJSON, &c.Failures); err != nil {
			return nil, err
		}
		if err := decodeAnswer(ansJSON, &c.Answer); err != nil {
			return nil, err
		}
		out = append(out, &c)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	for _, c := range out {
		if err := s.loadState(ctx, c); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (s *SQLiteCheckpointer) Prune(ctx context.Context, threadID string, keep []int) (int, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()

	keeping := make(map[int]bool, len(keep))
	for _, s := range keep {
		keeping[s] = true
	}

	rows, err := tx.QueryContext(ctx, `SELECT seq FROM checkpoints WHERE thread_id = ?`, threadID)
	if err != nil {
		return 0, err
	}
	var doomed []int
	for rows.Next() {
		var seq int
		if err := rows.Scan(&seq); err != nil {
			rows.Close()
			return 0, err
		}
		if !keeping[seq] {
			doomed = append(doomed, seq)
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}

	for _, seq := range doomed {
		if _, err := tx.ExecContext(ctx,
			`DELETE FROM checkpoint_channels WHERE thread_id = ? AND seq = ?`, threadID, seq); err != nil {
			return 0, err
		}
		if _, err := tx.ExecContext(ctx,
			`DELETE FROM checkpoints WHERE thread_id = ? AND seq = ?`, threadID, seq); err != nil {
			return 0, err
		}
	}

	// A value nothing references any more is dead weight. Content
	// addressing means it may still be referenced by a checkpoint that
	// survived, so this cannot delete by checkpoint alone.
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM channel_values
		 WHERE hash NOT IN (SELECT hash FROM checkpoint_channels)`); err != nil {
		return 0, err
	}

	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return len(doomed), nil
}

func (s *SQLiteCheckpointer) Threads(ctx context.Context) ([]string, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT DISTINCT thread_id FROM checkpoints ORDER BY thread_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []string{}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

// loadState fills in a checkpoint's channels from the content-addressed
// store.
func (s *SQLiteCheckpointer) loadState(ctx context.Context, c *Checkpoint) error {
	rows, err := s.db.QueryContext(ctx,
		`SELECT cc.channel, cv.value
		 FROM checkpoint_channels cc
		 JOIN channel_values cv ON cv.hash = cc.hash
		 WHERE cc.thread_id = ? AND cc.seq = ?`, c.ThreadID, c.Seq)
	if err != nil {
		return err
	}
	defer rows.Close()

	values := map[string]any{}
	for rows.Next() {
		var (
			name string
			raw  []byte
		)
		if err := rows.Scan(&name, &raw); err != nil {
			return err
		}
		v, err := decodeChannelValue(raw)
		if err != nil {
			return fmt.Errorf("decoding channel %q: %w", name, err)
		}
		values[name] = v
	}
	if err := rows.Err(); err != nil {
		return err
	}

	// Assigned even when the checkpoint has no channels, since a graph
	// declaring no state saves zero rows here and the executor dereferences
	// State on every step.
	c.State = &State{values: values}
	return nil
}

func scanCheckpoint(row *sql.Row, threadID string, seq int) (*Checkpoint, error) {
	var (
		c                                                                 Checkpoint
		nextJSON, attemptsJSON, settledJSON, firedJSON, abanJSON, ansJSON string
		payload, entriesJSON, failuresJSON                                string
		createdAt                                                         int64
		status                                                            int
	)
	err := row.Scan(&c.Node, &c.Depth, &status, &nextJSON, &attemptsJSON, &settledJSON, &firedJSON, &abanJSON, &ansJSON, &payload, &c.ParkSurface, &c.GraphName, &c.Fingerprint, &c.Error, &entriesJSON, &failuresJSON, &createdAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("%w: %q step %d", ErrNoCheckpoint, threadID, seq)
	}
	if err != nil {
		return nil, err
	}

	c.ThreadID = threadID
	c.Seq = seq
	c.Status = RunStatus(status)
	c.CreatedAt = timeFromUnixNano(createdAt)
	c.ParkPayload = payloadFromText(payload)
	if err := decodeInto(nextJSON, &c.Next); err != nil {
		return nil, err
	}
	if err := decodeInto(attemptsJSON, &c.Attempts); err != nil {
		return nil, err
	}
	if err := decodeInto(settledJSON, &c.Settled); err != nil {
		return nil, err
	}
	if err := decodeInto(firedJSON, &c.Fired); err != nil {
		return nil, err
	}
	if err := decodeAnswer(ansJSON, &c.Answer); err != nil {
		return nil, err
	}
	if err := decodeInto(abanJSON, &c.Abandoned); err != nil {
		return nil, err
	}
	if err := decodeInto(entriesJSON, &c.Entries); err != nil {
		return nil, err
	}
	if err := decodeInto(failuresJSON, &c.Failures); err != nil {
		return nil, err
	}
	return &c, nil
}

// decodeChannelValue decodes one channel's stored JSON.
//
// The decode asks for UseNumber so a number arrives as the digits that
// were written rather than as a float64 the decode has already rounded.
// Without it an integer past 2^53 comes back as its neighbour: a run that
// saved 9007199254740993 resumes holding 9007199254740992, and a node
// rendering that channel then sends a different prompt than it sent before
// the checkpoint. Nothing reports it, and the whole durability model rests
// on re-running a node being safe.
//
// The rule is then that a state number's identity is the decimal it was
// stored as: digits an int64 holds are an int64, and everything else is a
// float64. There is no threshold anywhere in it, because a rule that
// changed a value's Go type at some magnitude would make every reader that
// behaves differently by type behave differently by magnitude. Which type
// a value lands on is not a fact a reader may depend on, and the readers
// have been made insensitive to it: state.go's add reducer and
// internal/tools' resolveArgs each put the number into one form before
// using it, internal/functions/args.go already took any of the numeric
// types, and internal/models/inputs.go renders a whole float64 as the same
// integer these digits are read back as.
//
// The stored decimal cannot say whether it was written from an int64 or a
// float64, and past 2^53 the two readings differ. Reading it as the
// integer is the one that keeps a counter exact, and the float64 it came
// from is recovered to the last bit anyway, since the decimal stored for a
// float64 is by construction one that parses back to it.
//
// A json.Number never leaves this function. Every reader of state expects
// the Go shapes an ordinary decode produces, and a string-backed number
// would reach them as neither a number nor anything they handle.
func decodeChannelValue(raw []byte) (any, error) {
	var v any
	if err := decodeOne(raw, &v); err != nil {
		return nil, err
	}
	return decodedNumbers(v)
}

// DecodeChannelValue is decodeChannelValue for the one caller outside the
// package that puts a JSON document into state without going through the
// store: "agent run" reads an array or object --set value through it, so
// a number a person typed arrives in state as the decimal they typed
// rather than as the float64 a plain json.Unmarshal rounds it to on the
// way in (agentworker-rsc). It is exported rather than restated there
// because the rule above is the checkpoint decode's, and a second spelling
// of it is one that drifts.
func DecodeChannelValue(raw []byte) (any, error) {
	return decodeChannelValue(raw)
}

// decodeOne decodes exactly one stored JSON document into dst, with
// numbers arriving as json.Number so a caller decoding into an any can
// decide what each one becomes.
//
// A Decoder reads one value and leaves the rest of the stream alone, where
// json.Unmarshal rejects anything following it. Keeping that strictness is
// what stops "1 2" and `{"a":1}xyz` loading as valid state: a stored value
// that is not one JSON document is a corrupt row, and half of it is not a
// state to resume from.
func decodeOne(raw []byte, dst any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()

	if err := dec.Decode(dst); err != nil {
		return err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		if err == nil {
			return errors.New("unexpected data after the stored value")
		}
		return fmt.Errorf("unexpected data after the stored value: %w", err)
	}
	return nil
}

// decodedNumbers replaces every json.Number in a decoded value, at any
// depth, since a channel of counts is as ordinary as a bare count. The
// tree has just been decoded and nothing else holds it, so it is rewritten
// in place.
func decodedNumbers(v any) (any, error) {
	switch t := v.(type) {
	case json.Number:
		return numberValue(t)

	case []any:
		for i, e := range t {
			converted, err := decodedNumbers(e)
			if err != nil {
				return nil, err
			}
			t[i] = converted
		}
		return t, nil

	case map[string]any:
		for k, e := range t {
			converted, err := decodedNumbers(e)
			if err != nil {
				return nil, err
			}
			t[k] = converted
		}
		return t, nil
	}
	return v, nil
}

// numberValue turns one stored number into the Go type state holds it as.
//
// A number too large for a float64 is an error rather than an infinity,
// which is what json.Unmarshal did with it and what saving one back would
// fail on: encoding/json cannot write an infinity, so a state holding one
// could never be checkpointed again.
func numberValue(n json.Number) (any, error) {
	if i, err := n.Int64(); err == nil {
		return i, nil
	}
	f, err := n.Float64()
	if err != nil {
		return nil, fmt.Errorf("number %s: %w", n, err)
	}
	return f, nil
}

func decodeInto(raw string, dst any) error {
	if raw == "" {
		return nil
	}
	return json.Unmarshal([]byte(raw), dst)
}

// decodeAnswer decodes a checkpoint's stored answer.
//
// Answer.Writes is what a person supplied when approving a parked run, and
// the step that resumes the node merges it into state. It is therefore a
// state number by the time anything reads it, and it carries the same
// hazard a channel value does: decoded the ordinary way, an integer past
// 2^53 comes back as its neighbour, so a run approved against one account
// number resumes against a different one and nothing says so.
//
// The rule applied here is decodeChannelValue's, through the same
// decodedNumbers, rather than a second rule that resembles it. A write and
// a channel value land in the same state, and a number that read back
// differently depending on which of the two carried it would be worse than
// either reading on its own.
//
// Only Writes needs the conversion. Every other field of Answer decodes
// into a concrete type, and UseNumber changes nothing that is not being
// read into an any.
func decodeAnswer(raw string, dst **Answer) error {
	if raw == "" {
		return nil
	}
	if err := decodeOne([]byte(raw), dst); err != nil {
		return err
	}
	a := *dst
	if a == nil {
		return nil
	}
	for k, v := range a.Writes {
		converted, err := decodedNumbers(v)
		if err != nil {
			return err
		}
		a.Writes[k] = converted
	}
	return nil
}

// payloadFromText returns the stored park payload, mapping the empty
// column to a nil payload rather than to an empty non-nil one. A Runner
// reads the absence of a payload as "this call never parked", so the two
// have to stay distinguishable across a round trip.
func payloadFromText(raw string) json.RawMessage {
	if raw == "" {
		return nil
	}
	return json.RawMessage(raw)
}
