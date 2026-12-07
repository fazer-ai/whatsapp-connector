package store_test

import (
	"errors"
	"fmt"
	"slices"
	"testing"

	"go.mau.fi/whatsmeow/types"

	"github.com/fazer-ai/whatsapp-connector/internal/store"
)

const namedAccount = "5511999990001"

func namedOf(t *testing.T, scoped *store.Scoped, account string) []store.NamedContact {
	t.Helper()
	people, err := scoped.Named(t.Context(), account)
	if err != nil {
		t.Fatalf("Named: %v", err)
	}
	return people
}

func put(t *testing.T, scoped *store.Scoped, drop, add []store.NamedContact) {
	t.Helper()
	if err := scoped.PutNamed(t.Context(), namedAccount, drop, add); err != nil {
		t.Fatalf("PutNamed: %v", err)
	}
}

// What is dropped goes by its exact addresses and what is added is written, in one write
// (#440).
func TestTheRecordDropsAndAddsExactly(t *testing.T) {
	t.Parallel()
	container := open(t)
	pair(t, container, "sid-1", namedAccount)
	scoped := container.For("sid-1")

	put(t, scoped, nil, []store.NamedContact{{Phone: "5511999990101"}, {Phone: "5511999990102", LID: "200"}, {LID: "300"}})
	put(t, scoped, []store.NamedContact{{Phone: "5511999990101"}, {LID: "200"}}, []store.NamedContact{{Phone: "5511999990101", LID: "201"}})
	want := []store.NamedContact{{LID: "300"}, {Phone: "5511999990101", LID: "201"}, {Phone: "5511999990102", LID: "200"}}
	if got := namedOf(t, scoped, namedAccount); !slices.Equal(got, want) {
		t.Fatalf("on record: %v, want %v (a drop that names one address of a row is not that row)", got, want)
	}
}

// A book of a business is thousands of people, and the first one goes on record whole.
func TestARecordOfThousandsIsWrittenAtOnce(t *testing.T) {
	t.Parallel()
	container := open(t)
	pair(t, container, "sid-1", namedAccount)
	scoped := container.For("sid-1")

	var people []store.NamedContact
	for i := range 1000 {
		people = append(people, store.NamedContact{Phone: fmt.Sprintf("55119%07d", i)})
	}
	put(t, scoped, nil, people)
	if got := namedOf(t, scoped, namedAccount); len(got) != len(people) {
		t.Fatalf("on record: %d people, want %d", len(got), len(people))
	}
	put(t, scoped, people, nil)
	if got := namedOf(t, scoped, namedAccount); len(got) != 0 {
		t.Fatalf("on record after dropping them all: %d people", len(got))
	}
}

// A person is looked up by either address, and an empty one matches nobody.
func TestTheRecordIsReadUnderEitherAddress(t *testing.T) {
	t.Parallel()
	container := open(t)
	pair(t, container, "sid-1", namedAccount)
	scoped := container.For("sid-1")
	put(t, scoped, nil, []store.NamedContact{{Phone: "5511999990101", LID: "200"}, {Phone: "5511999990102"}, {LID: "300"}})

	cases := []struct {
		phone, lid string
		want       []store.NamedContact
	}{
		{"5511999990101", "", []store.NamedContact{{Phone: "5511999990101", LID: "200"}}},
		{"", "200", []store.NamedContact{{Phone: "5511999990101", LID: "200"}}},
		{"5511999990102", "300", []store.NamedContact{{LID: "300"}, {Phone: "5511999990102"}}},
		{"", "", nil},
	}
	for _, c := range cases {
		got, err := scoped.NamedUnder(t.Context(), namedAccount, c.phone, c.lid)
		if err != nil {
			t.Fatalf("NamedUnder: %v", err)
		}
		if !slices.Equal(got, c.want) {
			t.Errorf("under %q/%q: %v, want %v", c.phone, c.lid, got, c.want)
		}
	}
}

// The record is one session's: another session reads none of it.
func TestTheRecordIsKeptPerSession(t *testing.T) {
	t.Parallel()
	container := open(t)
	pair(t, container, "sid-1", namedAccount)
	pair(t, container, "sid-2", "5511999990002")
	put(t, container.For("sid-1"), nil, []store.NamedContact{{Phone: "5511999990101"}})
	if got := namedOf(t, container.For("sid-2"), namedAccount); len(got) != 0 {
		t.Fatalf("another session reads %v", got)
	}
}

// A write for an account the session is not paired with is refused in the write itself: a
// publish that lost a race with a pairing of another account went to that account's client.
func TestTheRecordRefusesAnotherAccount(t *testing.T) {
	t.Parallel()
	container := open(t)
	pair(t, container, "sid-1", namedAccount)
	scoped := container.For("sid-1")
	err := scoped.PutNamed(t.Context(), "5511999990009", nil, []store.NamedContact{{Phone: "5511999990101"}})
	if !errors.Is(err, store.ErrNotThisAccount) {
		t.Fatalf("a write for another account came back %v, want ErrNotThisAccount", err)
	}
	if err := container.For("sid-unpaired").PutNamed(t.Context(), namedAccount, nil, []store.NamedContact{{Phone: "5511999990101"}}); !errors.Is(err, store.ErrNotThisAccount) {
		t.Fatalf("a write for a session with no pairing came back %v, want ErrNotThisAccount", err)
	}
}

// Pairing another account leaves the record under its account, for the account paired
// again later. The same account back on a new device keeps it, and so does a repair that deletes the pairing before binding the same account again:
// the client that was shown the names is the same one. A forget that ends the session
// drops it.
func TestTheRecordFollowsTheAccount(t *testing.T) {
	t.Parallel()
	container := open(t)
	ctx := t.Context()
	pair(t, container, "sid-1", namedAccount)
	scoped := container.For("sid-1")
	put(t, scoped, nil, []store.NamedContact{{Phone: "5511999990101"}})

	if err := scoped.Bind(ctx, types.JID{User: namedAccount, Device: 77, Server: types.DefaultUserServer}); err != nil {
		t.Fatalf("Bind the same account: %v", err)
	}
	if got := namedOf(t, scoped, namedAccount); len(got) != 1 {
		t.Fatalf("the same account on a new device kept %v", got)
	}

	if err := scoped.ForgetCredentials(ctx); err != nil {
		t.Fatalf("ForgetCredentials: %v", err)
	}
	pair(t, container, "sid-1", namedAccount)
	if got := namedOf(t, scoped, namedAccount); len(got) != 1 {
		t.Fatalf("a repair of the same account kept %v, want the person it had", got)
	}

	pair(t, container, "sid-1", "5511999990009")
	if got := namedOf(t, scoped, "5511999990009"); len(got) != 0 {
		t.Fatalf("another account's pairing has %v on its record, want nothing", got)
	}
	if got := namedOf(t, scoped, namedAccount); len(got) != 1 {
		t.Fatalf("another account's pairing left %v of the last one's record, want the person it had", got)
	}

	pair(t, container, "sid-1", namedAccount)
	if got := namedOf(t, scoped, namedAccount); len(got) != 1 {
		t.Fatalf("the account paired again has %v on its record, want the person it had", got)
	}
	if err := scoped.ForgetCredentialsAndDesired(ctx); err != nil {
		t.Fatalf("ForgetCredentialsAndDesired: %v", err)
	}
	if got := namedOf(t, scoped, namedAccount); len(got) != 0 {
		t.Fatalf("a session that ended left %v", got)
	}
}

// Written by a session that lost the account, the record would have the next owner clear
// a name the stream never took.
func TestTheRecordFromASessionThatWasHandedOnIsRefused(t *testing.T) {
	t.Parallel()
	container := open(t)
	pair(t, container, "sid-1", namedAccount)
	scoped := container.For("sid-1")
	scoped.Drop()
	if err := scoped.PutNamed(t.Context(), namedAccount, nil, []store.NamedContact{{Phone: "5511999990101"}}); err == nil {
		t.Error("a session that was handed on wrote to the record")
	}
}
