package store

import (
	"context"
	"database/sql"
	"fmt"
	"time"
)

// NamedContact is a person this session has published with a saved name, by the addresses
// it knew them under when it did. Either address can be empty, never both.
type NamedContact struct {
	Phone string
	LID   string
}

// RememberNamed records people this session has just published with a saved name, so a
// later book that no longer has them can say their name is gone (#440). A person already
// recorded under either address is recorded again under the addresses given here, which
// is how one first seen under one address and later under both stays one person.
//
// Fenced: the record is read by whichever instance owns the session next, and one written
// by an instance that has lost the session would have the next owner clear a name for a
// publish that the stream refused.
func (s *Scoped) RememberNamed(ctx context.Context, people []NamedContact) error {
	if err := s.fence.held(); err != nil {
		return err
	}
	return s.container.rememberNamed(ctx, s.sid, people, time.Now())
}

// ForgetNamed drops people whose saved name this session has just published as gone, under
// either of their addresses.
//
// Fenced like the write: a session that lost the account dropping a person would leave the
// next owner nothing to clear when the name goes.
func (s *Scoped) ForgetNamed(ctx context.Context, people []NamedContact) error {
	if err := s.fence.held(); err != nil {
		return err
	}
	return s.container.forgetNamed(ctx, s.sid, people)
}

// NamedContacts lists the people this session has published with a saved name and not
// since as gone, in a fixed order.
func (s *Scoped) NamedContacts(ctx context.Context) ([]NamedContact, error) {
	return s.container.namedContacts(ctx, s.sid)
}

// personKey is the row a person is kept under: the number when it is known, which is the
// address every reader asks first, and the LID otherwise.
func personKey(person NamedContact) string {
	if person.Phone != "" {
		return person.Phone
	}
	return "lid:" + person.LID
}

func (c *Container) rememberNamed(ctx context.Context, sid string, people []NamedContact, now time.Time) error {
	if len(people) == 0 {
		return nil
	}
	tx, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("store: remember the named contacts of %s: %w", sid, err)
	}
	defer func() { _ = tx.Rollback() }()
	for _, person := range people {
		if person.Phone == "" && person.LID == "" {
			return fmt.Errorf("store: a named contact of %s needs an address", sid)
		}
		if err := forgetPerson(ctx, c, tx, sid, person); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, c.rebind(`
			INSERT INTO wac_named_contact (sid, person, phone, lid, named_at) VALUES (?, ?, ?, ?, ?)`),
			sid, personKey(person), person.Phone, person.LID, now.UnixMilli()); err != nil {
			return fmt.Errorf("store: remember a named contact of %s: %w", sid, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("store: remember the named contacts of %s: %w", sid, err)
	}
	return nil
}

func (c *Container) forgetNamed(ctx context.Context, sid string, people []NamedContact) error {
	if len(people) == 0 {
		return nil
	}
	tx, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("store: forget the named contacts of %s: %w", sid, err)
	}
	defer func() { _ = tx.Rollback() }()
	for _, person := range people {
		if err := forgetPerson(ctx, c, tx, sid, person); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("store: forget the named contacts of %s: %w", sid, err)
	}
	return nil
}

// forgetPerson deletes every row that names the person by either address. An empty address
// matches nothing, so a person known by one address does not take everybody known only by
// the other with them.
func forgetPerson(ctx context.Context, c *Container, tx *sql.Tx, sid string, person NamedContact) error {
	if _, err := tx.ExecContext(ctx, c.rebind(`
		DELETE FROM wac_named_contact WHERE sid = ? AND (
			(phone <> '' AND phone = ?) OR (lid <> '' AND lid = ?))`),
		sid, person.Phone, person.LID); err != nil {
		return fmt.Errorf("store: forget a named contact of %s: %w", sid, err)
	}
	return nil
}

func (c *Container) namedContacts(ctx context.Context, sid string) ([]NamedContact, error) {
	rows, err := c.db.QueryContext(ctx,
		c.rebind(`SELECT phone, lid FROM wac_named_contact WHERE sid = ? ORDER BY person`), sid)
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
