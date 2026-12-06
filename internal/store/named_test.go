package store_test

import (
	"slices"
	"testing"

	"go.mau.fi/whatsmeow/types"

	"github.com/fazer-ai/whatsapp-connector/internal/store"
)

func namedOf(t *testing.T, scoped *store.Scoped) []store.NamedContact {
	t.Helper()
	people, err := scoped.NamedContacts(t.Context())
	if err != nil {
		t.Fatalf("NamedContacts: %v", err)
	}
	return people
}

// A person first named under one address and later under both is one person on record,
// and forgetting them under either address forgets them (#440).
func TestANamedContactIsOnePersonWhicheverAddressNamesThem(t *testing.T) {
	t.Parallel()
	container := open(t)
	ctx := t.Context()
	pair(t, container, "sid-1", "5511999990001")
	scoped := container.For("sid-1")

	if err := scoped.RememberNamed(ctx, []store.NamedContact{{LID: "200"}, {Phone: "5511999990102"}}); err != nil {
		t.Fatalf("RememberNamed: %v", err)
	}
	if err := scoped.RememberNamed(ctx, []store.NamedContact{{Phone: "5511999990101", LID: "200"}}); err != nil {
		t.Fatalf("RememberNamed: %v", err)
	}
	want := []store.NamedContact{{Phone: "5511999990101", LID: "200"}, {Phone: "5511999990102"}}
	if got := namedOf(t, scoped); !slices.Equal(got, want) {
		t.Fatalf("on record: %v, want %v", got, want)
	}

	if err := scoped.ForgetNamed(ctx, []store.NamedContact{{LID: "200"}}); err != nil {
		t.Fatalf("ForgetNamed: %v", err)
	}
	if got := namedOf(t, scoped); !slices.Equal(got, []store.NamedContact{{Phone: "5511999990102"}}) {
		t.Fatalf("after forgetting the LID, on record: %v, want only the other person", got)
	}
}

// An address that is empty matches nobody: forgetting a person known only by their number
// does not take everybody else known only by a number, or only by a LID, with them.
func TestForgettingByOneAddressLeavesPeopleWithoutIt(t *testing.T) {
	t.Parallel()
	container := open(t)
	ctx := t.Context()
	pair(t, container, "sid-1", "5511999990001")
	scoped := container.For("sid-1")

	if err := scoped.RememberNamed(ctx, []store.NamedContact{{Phone: "5511999990101"}, {Phone: "5511999990102"}, {LID: "300"}, {LID: "301"}}); err != nil {
		t.Fatalf("RememberNamed: %v", err)
	}
	if err := scoped.ForgetNamed(ctx, []store.NamedContact{{Phone: "5511999990101"}, {LID: "300"}}); err != nil {
		t.Fatalf("ForgetNamed: %v", err)
	}
	want := []store.NamedContact{{Phone: "5511999990102"}, {LID: "301"}}
	if got := namedOf(t, scoped); !slices.Equal(got, want) {
		t.Fatalf("on record: %v, want %v", got, want)
	}
}

// The record is one session's: another session reads none of it.
func TestNamedContactsAreKeptPerSession(t *testing.T) {
	t.Parallel()
	container := open(t)
	ctx := t.Context()
	pair(t, container, "sid-1", "5511999990001")
	pair(t, container, "sid-2", "5511999990002")

	if err := container.For("sid-1").RememberNamed(ctx, []store.NamedContact{{Phone: "5511999990101"}}); err != nil {
		t.Fatalf("RememberNamed: %v", err)
	}
	if got := namedOf(t, container.For("sid-2")); len(got) != 0 {
		t.Fatalf("another session reads %v", got)
	}
}

// Pairing another account drops the record, because the next account's book would clear
// names it never gave. The same account paired on a new device keeps it: the client that
// was shown the names is the same one.
func TestPairingAnotherAccountDropsTheNamedContacts(t *testing.T) {
	t.Parallel()
	container := open(t)
	ctx := t.Context()
	pair(t, container, "sid-1", "5511999990001")
	scoped := container.For("sid-1")
	if err := scoped.RememberNamed(ctx, []store.NamedContact{{Phone: "5511999990101"}}); err != nil {
		t.Fatalf("RememberNamed: %v", err)
	}

	again, err := types.ParseJID("5511999990001:77@s.whatsapp.net")
	if err != nil {
		t.Fatalf("ParseJID: %v", err)
	}
	if err := scoped.Bind(ctx, again); err != nil {
		t.Fatalf("Bind the same account: %v", err)
	}
	if got := namedOf(t, scoped); len(got) != 1 {
		t.Fatalf("the same account on a new device kept %v, want the person it had", got)
	}

	other, err := types.ParseJID("5511999990009:78@s.whatsapp.net")
	if err != nil {
		t.Fatalf("ParseJID: %v", err)
	}
	if err := scoped.Bind(ctx, other); err != nil {
		t.Fatalf("Bind another account: %v", err)
	}
	if got := namedOf(t, scoped); len(got) != 0 {
		t.Fatalf("another account inherited %v", got)
	}
}

// Written by a session that lost the account, the record would have the next owner clear
// a name the stream never took.
func TestNamedContactsFromASessionThatWasHandedOnAreRefused(t *testing.T) {
	t.Parallel()
	container := open(t)
	ctx := t.Context()
	pair(t, container, "sid-1", "5511999990001")
	scoped := container.For("sid-1")
	scoped.Drop()

	if err := scoped.RememberNamed(ctx, []store.NamedContact{{Phone: "5511999990101"}}); err == nil {
		t.Error("a session that was handed on recorded a named contact")
	}
	if err := scoped.ForgetNamed(ctx, []store.NamedContact{{Phone: "5511999990101"}}); err == nil {
		t.Error("a session that was handed on forgot a named contact")
	}
}
