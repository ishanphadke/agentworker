package memory

import (
	"context"
	"database/sql"
	"fmt"
	"time"
)

// Block is one intro/ tier entry.
type Block struct {
	Label   string
	Content string
}

// Record is one archival tier entry. SupersededBy is empty while the
// record is live and names its replacement once it has been superseded.
type Record struct {
	ID           string
	Content      string
	Thread       string
	Seq          int
	CreatedAt    time.Time
	SupersededBy string
}

// Blocks returns every intro/ block committed on ref, which is a group
// name or a run branch, ordered by label. Uncommitted working-set state
// is never visible.
func (s *Store) Blocks(ctx context.Context, ref string) ([]Block, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	conn, err := s.db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	if err := useBranch(ctx, conn, ref); err != nil {
		return nil, err
	}
	rows, err := conn.QueryContext(ctx,
		"SELECT label, content FROM blocks AS OF 'HEAD' ORDER BY label")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Block
	for rows.Next() {
		var b Block
		if err := rows.Scan(&b.Label, &b.Content); err != nil {
			return nil, err
		}
		out = append(out, b)
	}
	return out, rows.Err()
}

// Records returns the live records committed on ref, oldest first.
// Superseded records are excluded by query: retrieval never resurrects a
// dead belief, and GetRecord remains the audit path to one.
func (s *Store) Records(ctx context.Context, ref string) ([]Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	conn, err := s.db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	if err := useBranch(ctx, conn, ref); err != nil {
		return nil, err
	}
	rows, err := conn.QueryContext(ctx,
		`SELECT id, content, source_thread, source_seq, created_at, superseded_by
		FROM records AS OF 'HEAD'
		WHERE superseded_by IS NULL
		ORDER BY created_at, id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Record
	for rows.Next() {
		r, err := scanRecord(rows.Scan)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// Snapshot returns ref's blocks and its live record count as one
// consistent pair: both reads run on one pinned connection under one hold
// of the store lock, so a merge landing between them cannot yield a pair
// that matches no committed head. load_memory builds its index from this
// rather than pairing Blocks with a separate count, which would read the
// branch twice and could tear.
func (s *Store) Snapshot(ctx context.Context, ref string) ([]Block, int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	conn, err := s.db.Conn(ctx)
	if err != nil {
		return nil, 0, err
	}
	defer conn.Close()
	if err := useBranch(ctx, conn, ref); err != nil {
		return nil, 0, err
	}

	rows, err := conn.QueryContext(ctx,
		"SELECT label, content FROM blocks AS OF 'HEAD' ORDER BY label")
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	var blocks []Block
	for rows.Next() {
		var b Block
		if err := rows.Scan(&b.Label, &b.Content); err != nil {
			return nil, 0, err
		}
		blocks = append(blocks, b)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	// Closed before the next query rather than left to the defer, because
	// the two share one pinned connection.
	rows.Close()

	var records int
	if err := conn.QueryRowContext(ctx,
		"SELECT count(*) FROM records AS OF 'HEAD' WHERE superseded_by IS NULL").Scan(&records); err != nil {
		return nil, 0, fmt.Errorf("counting records on %s: %w", ref, err)
	}
	return blocks, records, nil
}

// GetRecord returns the record with id on ref whether or not it has been
// superseded, so a supersession chain can be audited. A missing id
// reports ErrRecordNotFound.
func (s *Store) GetRecord(ctx context.Context, ref, id string) (Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	conn, err := s.db.Conn(ctx)
	if err != nil {
		return Record{}, err
	}
	defer conn.Close()
	if err := useBranch(ctx, conn, ref); err != nil {
		return Record{}, err
	}
	row := conn.QueryRowContext(ctx,
		`SELECT id, content, source_thread, source_seq, created_at, superseded_by
		FROM records AS OF 'HEAD' WHERE id = ?`, id)
	r, err := scanRecord(row.Scan)
	if err == sql.ErrNoRows {
		return Record{}, fmt.Errorf("%w: %s on %s", ErrRecordNotFound, id, ref)
	}
	if err != nil {
		return Record{}, err
	}
	return r, nil
}

func scanRecord(scan func(...any) error) (Record, error) {
	var r Record
	var created any
	var by sql.NullString
	if err := scan(&r.ID, &r.Content, &r.Thread, &r.Seq, &created, &by); err != nil {
		return Record{}, err
	}
	t, err := asTime(created)
	if err != nil {
		return Record{}, err
	}
	r.CreatedAt = t
	r.SupersededBy = by.String
	return r, nil
}

func asTime(v any) (time.Time, error) {
	switch t := v.(type) {
	case time.Time:
		return t, nil
	case []byte:
		return parseDoltTime(string(t))
	case string:
		return parseDoltTime(t)
	default:
		return time.Time{}, fmt.Errorf("unexpected created_at type %T", v)
	}
}

func parseDoltTime(s string) (time.Time, error) {
	for _, layout := range []string{"2006-01-02 15:04:05.999999", "2006-01-02 15:04:05"} {
		if t, err := time.Parse(layout, s); err == nil {
			return t.UTC(), nil
		}
	}
	return time.Time{}, fmt.Errorf("unparseable created_at %q", s)
}
