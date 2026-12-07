package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
)

// NamedContact is a person a session has published with a saved name, by the addresses it
// knew them under. Either address can be empty, never both.
type NamedContact struct {
	Phone string
	LID   string
}

// ErrNotThisAccount is a write to the record of an account the session is no longer
// paired with: the publish it describes went to that account's client, and the next
// account's record has no business holding it.
var ErrNotThisAccount = errors.New("store: the session is not paired with this account")

// namedBatch bounds the rows one statement writes or deletes, well under the parameter
// limits of both dialects.
const namedBatch = 200

// PutNamed changes the record of what this session's client was shown with a saved name
// (#440): the people in drop go, by their exact addresses, and the people in add are
// written. Both in one transaction, and only while the session is paired with account,
// which the transaction checks: a write that lost a race with a pairing of another
// account is refused with ErrNotThisAccount rather than landing in that account's record.
//
// Fenced: the record is read by whichever instance owns the session next.
func (s *Scoped) PutNamed(ctx context.Context, account string, drop, add []NamedContact) error {
	if err := s.fence.held(); err != nil {
		return err
	}
	return s.container.putNamed(ctx, s.sid, account, drop, add, time.Now())
}

// Named lists the people on account's record, in a fixed order.
func (s *Scoped) Named(ctx context.Context, account string) ([]NamedContact, error) {
	return s.container.named(ctx, s.sid, account, "", "")
}

// NamedUnder lists the people on account's record known by either of these addresses. An
// empty address matches nobody.
func (s *Scoped) NamedUnder(ctx context.Context, account, phone, lid string) ([]NamedContact, error) {
	if phone == "" && lid == "" {
		return nil, nil
	}
	return s.container.named(ctx, s.sid, account, phone, lid)
}

func (c *Container) putNamed(ctx context.Context, sid, account string, drop, add []NamedContact, now time.Time) error {
	if len(drop) == 0 && len(add) == 0 {
		return nil
	}
	if account == "" {
		return fmt.Errorf("store: the named contacts of %s need an account", sid)
	}
	for _, person := range add {
		if person.Phone == "" && person.LID == "" {
			return fmt.Errorf("store: a named contact of %s needs an address", sid)
		}
	}
	tx, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("store: write the named contacts of %s: %w", sid, err)
	}
	defer func() { _ = tx.Rollback() }()
	// The pairing's row is held to the end of the write, so a bind of another account waits
	// for it, and a write that read the previous account either lands before the bind or is
	// refused after it. SQLite has one connection and runs the two one after the other
	// already.
	check := `SELECT account FROM wac_session_device WHERE sid = ?`
	if c.dialect == dialectPostgres {
		check += ` FOR UPDATE`
	}
	var paired string
	err = tx.QueryRowContext(ctx, c.rebind(check), sid).Scan(&paired)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && paired != account) {
		return fmt.Errorf("store: write the named contacts of %s for %s: %w", sid, account, ErrNotThisAccount)
	}
	if err != nil {
		return fmt.Errorf("store: write the named contacts of %s: %w", sid, err)
	}
	for start := 0; start < len(drop); start += namedBatch {
		batch := drop[start:min(start+namedBatch, len(drop))]
		match := strings.TrimSuffix(strings.Repeat("(phone = ? AND lid = ?) OR ", len(batch)), " OR ")
		args := []any{sid, account}
		for _, person := range batch {
			args = append(args, person.Phone, person.LID)
		}
		if _, err := tx.ExecContext(ctx, c.rebind(
			`DELETE FROM wac_named_contact WHERE sid = ? AND account = ? AND (`+match+`)`), args...); err != nil {
			return fmt.Errorf("store: drop named contacts of %s: %w", sid, err)
		}
	}
	for start := 0; start < len(add); start += namedBatch {
		batch := add[start:min(start+namedBatch, len(add))]
		rows := strings.TrimSuffix(strings.Repeat("(?, ?, ?, ?, ?), ", len(batch)), ", ")
		args := make([]any, 0, 5*len(batch))
		for _, person := range batch {
			args = append(args, sid, account, person.Phone, person.LID, now.UnixMilli())
		}
		if _, err := tx.ExecContext(ctx, c.rebind(`
			INSERT INTO wac_named_contact (sid, account, phone, lid, named_at) VALUES `+rows+`
			ON CONFLICT (sid, account, phone, lid) DO NOTHING`), args...); err != nil {
			return fmt.Errorf("store: record named contacts of %s: %w", sid, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("store: write the named contacts of %s: %w", sid, err)
	}
	return nil
}

func (c *Container) named(ctx context.Context, sid, account, phone, lid string) ([]NamedContact, error) {
	query := `SELECT phone, lid FROM wac_named_contact WHERE sid = ? AND account = ?`
	args := []any{sid, account}
	if phone != "" || lid != "" {
		query += ` AND ((phone <> '' AND phone = ?) OR (lid <> '' AND lid = ?))`
		args = append(args, phone, lid)
	}
	rows, err := c.db.QueryContext(ctx, c.rebind(query+` ORDER BY phone, lid`), args...)
	if err != nil {
		return nil, fmt.Errorf("store: read the named contacts of %s: %w", sid, err)
	}
	defer func() { _ = rows.Close() }()
	var people []NamedContact
	for rows.Next() {
		var person NamedContact
		if err := rows.Scan(&person.Phone, &person.LID); err != nil {
			return nil, fmt.Errorf("store: read the named contacts of %s: %w", sid, err)
		}
		people = append(people, person)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: read the named contacts of %s: %w", sid, err)
	}
	return people, nil
}
