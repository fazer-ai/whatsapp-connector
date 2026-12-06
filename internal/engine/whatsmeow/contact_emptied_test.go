package whatsmeow

import (
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	wm "go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/appstate"
	waTypes "go.mau.fi/whatsmeow/types"
	waEvents "go.mau.fi/whatsmeow/types/events"

	"github.com/rs/zerolog"

	"github.com/fazer-ai/whatsapp-connector/internal/protocol"
	"github.com/fazer-ai/whatsapp-connector/internal/store"
)

// fullSync has the phone resend the book and reads what the session publishes for it,
// settled as published, then waits for the worker to finish writing down what went out.
func fullSync(t *testing.T, session *Session) []map[string]any {
	t.Helper()
	session.handle(&waEvents.AppStateSyncComplete{Name: appstate.WAPatchCriticalUnblockLow})
	contacts := contactUpdates(t, session)
	drain(t, session)
	return contacts
}

// entriesFor are the entries of a publish that name the person by either address, keyed by
// what they say: the name, or "" for a `null`.
func entriesFor(contacts []map[string]any, phone, lid string) []string {
	var said []string
	for _, contact := range contacts {
		party, _ := contact["party"].(map[string]any)
		if (phone == "" || party["phone"] != phone) && (lid == "" || party["lid"] != lid) {
			continue
		}
		name, named := contact["saved_name"].(string)
		if _, present := contact["saved_name"]; !present {
			continue
		}
		if !named {
			name = ""
		}
		said = append(said, name)
	}
	return said
}

func emptyRow(t *testing.T, session *Session, jid waTypes.JID) {
	t.Helper()
	if err := session.current().Store.Contacts.PutContactName(t.Context(), jid, "", ""); err != nil {
		t.Fatalf("empty the contact %s: %v", jid, err)
	}
}

// decodeContacts is the entries of a contact.updated read without settling it.
func decodeContacts(t *testing.T, payload []byte) []map[string]any {
	t.Helper()
	listed, _ := decode(t, payload)["contacts"].([]any)
	contacts := make([]map[string]any, 0, len(listed))
	for _, one := range listed {
		contact, _ := one.(map[string]any)
		contacts = append(contacts, contact)
	}
	return contacts
}

func phoneJID(phone string) waTypes.JID { return waTypes.NewJID(phone, waTypes.DefaultUserServer) }

// A contact emptied on the phone while no session was there comes back from a full sync as
// a row with no name and no event. A client that was shown the name hears it is gone, and
// hears it once (#440).
func TestABookClearsANameItNoLongerHas(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	drain(t, session)
	renameOnThePhone(t, session, "5511999990101", "Ana")
	if said := entriesFor(contactUpdates(t, session), "5511999990101", ""); len(said) != 1 || said[0] != "Ana" {
		t.Fatalf("the rename published %v, want Ana", said)
	}
	drain(t, session)

	emptyRow(t, session, phoneJID("5511999990101"))
	saveContact(t, session, "5511999990102", "", "Bruno")
	contacts := fullSync(t, session)
	if said := entriesFor(contacts, "5511999990101", ""); len(said) != 1 || said[0] != "" {
		t.Fatalf("the book said %v about the emptied contact, want one null", said)
	}
	if said := entriesFor(contacts, "5511999990102", ""); len(said) != 1 || said[0] != "Bruno" {
		t.Fatalf("the book said %v about Bruno", said)
	}
	if last := contacts[len(contacts)-1]; last["saved_name"] != nil {
		t.Errorf("the book ends on %v, want the cleared name after every name it gives", last)
	}

	// The next book has nothing new to say about her.
	if said := entriesFor(fullSync(t, session), "5511999990101", ""); len(said) != 0 {
		t.Fatalf("a second book repeated %v", said)
	}
}

// Somebody the account has only met, under their push name, was never shown with a name,
// and a book has nothing to clear for them.
func TestABookDoesNotClearANameItNeverGave(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	drain(t, session)
	if _, _, err := session.current().Store.Contacts.PutPushName(t.Context(), phoneJID("5511999990103"), "Carla"); err != nil {
		t.Fatalf("PutPushName: %v", err)
	}
	saveContact(t, session, "5511999990102", "", "Bruno")
	contacts := fullSync(t, session)
	if said := entriesFor(contacts, "5511999990103", ""); len(said) != 0 {
		t.Fatalf("the book said %v about a contact only met", said)
	}
	if len(contacts) != 1 {
		t.Errorf("the book published %v, want Bruno alone", contacts)
	}
}

// The book's own names go on record too: one it gave and later lost is cleared by the next.
func TestANameTheBookGaveIsClearedByTheNextBook(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	drain(t, session)
	saveContact(t, session, "5511999990101", "", "Ana")
	fullSync(t, session)
	emptyRow(t, session, phoneJID("5511999990101"))
	if said := entriesFor(fullSync(t, session), "5511999990101", ""); len(said) != 1 || said[0] != "" {
		t.Fatalf("the second book said %v, want one null", said)
	}
}

// A person known by both addresses is one person, and their name goes once.
func TestAPersonKnownByBothAddressesIsClearedOnce(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	drain(t, session)
	phone, lid := phoneJID("5511999990101"), waTypes.NewJID("201", waTypes.HiddenUserServer)
	knownPair(t, session, phone, lid)
	drain(t, session)
	renameOnThePhone(t, session, phone.User, "Ana")
	contactUpdates(t, session)
	drain(t, session)

	emptyRow(t, session, phone)
	emptyRow(t, session, lid)
	contacts := fullSync(t, session)
	if said := entriesFor(contacts, phone.User, lid.User); len(said) != 1 || said[0] != "" {
		t.Fatalf("the book said %v about the person, want one null", said)
	}
}

// A clear the phone sent while the session was connected has already told the client, and
// takes the person off the record: the next book does not say it again.
func TestAClearAlreadyPublishedIsNotRepeatedByABook(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	drain(t, session)
	renameOnThePhone(t, session, "5511999990101", "Ana")
	contactUpdates(t, session)
	drain(t, session)
	renameOnThePhone(t, session, "5511999990101", "")
	if said := entriesFor(contactUpdates(t, session), "5511999990101", ""); len(said) != 1 || said[0] != "" {
		t.Fatalf("the clear published %v", said)
	}
	drain(t, session)

	saveContact(t, session, "5511999990102", "", "Bruno")
	if said := entriesFor(fullSync(t, session), "5511999990101", ""); len(said) != 0 {
		t.Fatalf("the book repeated %v", said)
	}
}

// A change the stream refused told the client nothing, and is not on record: a book after
// it has no name of hers to clear.
func TestARefusedChangeIsNotOnRecord(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	drain(t, session)
	renameOnThePhone(t, session, "5511999990101", "Ana")
	settledUpdates(t, session, errors.New("the stream is down"))
	drain(t, session)
	if people := onRecord(t, session); len(people) != 0 {
		t.Fatalf("on record after a refused publish: %v", people)
	}
}

func onRecord(t *testing.T, session *Session) []store.NamedContact {
	t.Helper()
	people, err := session.store.Named(t.Context(), session.pairedAccount())
	if err != nil {
		t.Fatalf("Named: %v", err)
	}
	return people
}

// The record is in the store, so the next owner of the session clears a name the previous
// one gave, on the book of its first connection.
func TestTheNextOwnerClearsANameThePreviousOneGave(t *testing.T) {
	t.Parallel()

	first, container := newTestSession(t, "5511999990001")
	drain(t, first)
	renameOnThePhone(t, first, "5511999990101", "Ana")
	contactUpdates(t, first)
	drain(t, first)
	emptyRow(t, first, phoneJID("5511999990101"))
	saveContact(t, first, "5511999990102", "", "Bruno")
	if err := first.Close(); err != nil {
		t.Fatalf("close the first owner: %v", err)
	}

	scoped := container.For(first.sid)
	device, err := scoped.Device(t.Context())
	if err != nil {
		t.Fatalf("Device: %v", err)
	}
	second := newSession(t.Context(), first.sid, wm.NewClient(device, nil), scoped, MediaOptions{}, nil,
		zerolog.Nop(), newLibraryLogger(zerolog.Nop(), first.sid))
	t.Cleanup(func() { _ = second.Close() })

	second.handle(&waEvents.Connected{})
	emission := untilContacts(t, second)
	emission.Settle(nil)
	contacts := decodeContacts(t, emission.Payload)
	if said := entriesFor(contacts, "5511999990101", ""); len(said) != 1 || said[0] != "" {
		t.Fatalf("the new owner's book said %v about the emptied contact, want one null", said)
	}
	if said := entriesFor(contacts, "5511999990102", ""); len(said) != 1 || said[0] != "Bruno" {
		t.Fatalf("the new owner's book said %v about Bruno", said)
	}
}

// Pairing another account on the session leaves the last one's names behind: the next
// account's book has nothing of theirs to clear.
func TestAnotherAccountsBookDoesNotClearTheLastOnesNames(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	drain(t, session)
	renameOnThePhone(t, session, "5511999990101", "Ana")
	contactUpdates(t, session)
	drain(t, session)

	next := waTypes.JID{User: "5511999990009", Device: 13, Server: waTypes.DefaultUserServer}
	if err := session.store.Bind(t.Context(), next); err != nil {
		t.Fatalf("Bind: %v", err)
	}
	session.aliases.forget()
	emptyRow(t, session, phoneJID("5511999990101"))
	saveContact(t, session, "5511999990102", "", "Bruno")
	contacts := fullSync(t, session)
	if said := entriesFor(contacts, "5511999990101", ""); len(said) != 0 {
		t.Fatalf("the next account's book said %v about the last one's contact", said)
	}
}

// A publish that settles after the session paired another account went to the last
// account's client, and the next account's record does not take its names.
func TestAPublishForTheLastAccountIsNotRecordedForTheNext(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	drain(t, session)
	renameOnThePhone(t, session, "5511999990101", "Ana")
	held := next(t, session)
	other := waTypes.JID{User: "5511999990009", Device: 13, Server: waTypes.DefaultUserServer}
	if err := session.store.Bind(t.Context(), other); err != nil {
		t.Fatalf("Bind: %v", err)
	}
	held.Settle(nil)
	drain(t, session)
	session.contacts.mu.Lock()
	left := len(session.contacts.jobs)
	session.contacts.mu.Unlock()
	if left != 0 {
		t.Errorf("the publish left %d jobs to try again, for a record that is not this account's any more", left)
	}
	for _, account := range []string{"5511999990009", "5511999990001"} {
		if people, err := session.store.Named(t.Context(), account); err != nil || len(people) != 0 {
			t.Fatalf("on the record of %s: %v (%v)", account, people, err)
		}
	}
}

// A person the book names under one of their addresses is in the book, whichever address
// that is: one named when only their LID was known, and in the book later under both.
func TestAPersonNamedUnderTheirLIDIsInABookThatAlsoHasTheirNumber(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	drain(t, session)
	phone, lid := phoneJID("5511999990101"), waTypes.NewJID("202", waTypes.HiddenUserServer)
	renameUnder(t, session, lid, "Ana")
	if said := entriesFor(contactUpdates(t, session), "", lid.User); len(said) != 1 || said[0] != "Ana" {
		t.Fatalf("the rename under the LID published %v", said)
	}
	drain(t, session)
	knownPair(t, session, phone, lid)
	drain(t, session)

	contacts := fullSync(t, session)
	if said := entriesFor(contacts, phone.User, lid.User); len(said) != 1 || said[0] != "Ana" {
		t.Fatalf("the book said %v about her, want her name once and no null", said)
	}
}

// Without the record a book cannot say which names are gone, and published without it it
// would leave them standing: it stays at the head of the queue for the next connection.
func TestABookWaitsWhenTheRecordCannotBeRead(t *testing.T) {
	t.Parallel()

	session, container := newTestSession(t, "5511999990001")
	drain(t, session)
	if _, err := container.DB().ExecContext(t.Context(), `DROP TABLE wac_named_contact`); err != nil {
		t.Fatalf("drop the record: %v", err)
	}
	saveContact(t, session, "5511999990102", "", "Bruno")
	session.handle(&waEvents.AppStateSyncComplete{Name: appstate.WAPatchCriticalUnblockLow})
	drain(t, session)
	assertKept(t, session, "the book")
}

// assertKept is the worker stopped with one job left at the head of the queue, which is
// what the next connection tries again.
func assertKept(t *testing.T, session *Session, what string) {
	t.Helper()
	if session.contactsRunning() {
		t.Fatal("the worker is still running after drain")
	}
	session.contacts.mu.Lock()
	kept := len(session.contacts.jobs)
	session.contacts.mu.Unlock()
	if kept != 1 {
		t.Fatalf("%s left %d jobs in the queue, want itself kept for the next connection", what, kept)
	}
}

// A name the stream took that cannot go on record is kept to be published and recorded
// again, rather than leaving a name nothing could clear later.
func TestAChangeThatCannotGoOnRecordIsKept(t *testing.T) {
	t.Parallel()

	session, container := newTestSession(t, "5511999990001")
	drain(t, session)
	renameOnThePhone(t, session, "5511999990101", "Ana")
	held := next(t, session)
	if _, err := container.DB().ExecContext(t.Context(), `DROP TABLE wac_named_contact`); err != nil {
		t.Fatalf("drop the record: %v", err)
	}
	held.Settle(nil)
	drain(t, session)
	assertKept(t, session, "the rename")
}

// A book larger than a batch puts each batch the stream took on record before the next, so
// one that stops partway leaves on record what the client was shown.
func TestABookThatStopsPartwayRecordsWhatWentOut(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	drain(t, session)
	for i := range addressBookBatch + 10 {
		saveContact(t, session, fmt.Sprintf("55119%07d", i), "", fmt.Sprintf("Pessoa %d", i))
	}
	session.handle(&waEvents.AppStateSyncComplete{Name: appstate.WAPatchCriticalUnblockLow})
	contactUpdates(t, session)
	settledUpdates(t, session, errors.New("the stream is down"))
	drain(t, session)
	if people := onRecord(t, session); len(people) != addressBookBatch {
		t.Fatalf("on record: %d people, want the %d of the batch that went out", len(people), addressBookBatch)
	}
}

// A person on record under their number and LID, named again by their number alone, stays
// on record under both: a book that later names them by their LID alone still has them. A
// clear takes the person off whichever address it names them by.
func TestARecordKeepsTheAddressAnEntryLeftOut(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		record  []store.NamedContact
		entries []contactUpdate
		want    []store.NamedContact
	}{
		{"a name by number keeps the LID", []store.NamedContact{{Phone: "5511999990101", LID: "200"}},
			[]contactUpdate{named("5511999990101", "", "Ana")}, []store.NamedContact{{Phone: "5511999990101", LID: "200"}}},
		{"a name by LID keeps the number", []store.NamedContact{{Phone: "5511999990101", LID: "200"}},
			[]contactUpdate{named("", "200", "Ana")}, []store.NamedContact{{Phone: "5511999990101", LID: "200"}}},
		{"a new person goes on", nil,
			[]contactUpdate{named("", "300", "Carla")}, []store.NamedContact{{LID: "300"}}},
		{"a clear by one address takes the person off", []store.NamedContact{{Phone: "5511999990102", LID: "201"}},
			[]contactUpdate{named("", "201", "")}, nil},
		{"a number's new holder leaves the previous one", []store.NamedContact{{Phone: "5511999990101", LID: "200"}},
			[]contactUpdate{named("5511999990101", "202", "Bia")},
			[]store.NamedContact{{Phone: "5511999990101", LID: "200"}, {Phone: "5511999990101", LID: "202"}}},
	}
	for _, c := range cases {
		if got := reconcileNamed(c.record, c.entries); !slices.Equal(got, c.want) {
			t.Errorf("%s: record after %v, want %v", c.name, got, c.want)
		}
	}
}

// A number now held by somebody else is not the person on record under it: the book clears
// the one who left, by the address nobody in the book holds, and names the new holder.
func TestABookClearsANumbersPreviousHolderByTheirLID(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	drain(t, session)
	if err := session.store.PutNamed(t.Context(), session.pairedAccount(), nil,
		[]store.NamedContact{{Phone: "5511999990101", LID: "201"}}); err != nil {
		t.Fatalf("PutNamed: %v", err)
	}
	phone, newLID := phoneJID("5511999990101"), waTypes.NewJID("202", waTypes.HiddenUserServer)
	knownPair(t, session, phone, newLID)
	drain(t, session)
	saveContact(t, session, phone.User, "", "Bia")

	contacts := fullSync(t, session)
	var cleared, kept []map[string]any
	for _, contact := range contacts {
		if contact["saved_name"] == nil {
			cleared = append(cleared, contact)
		} else {
			kept = append(kept, contact)
		}
	}
	if len(cleared) != 1 || len(kept) != 1 {
		t.Fatalf("the book published %v, want Bia and one clear", contacts)
	}
	party, _ := cleared[0]["party"].(map[string]any)
	if party["lid"] != "201" || party["phone"] != nil {
		t.Errorf("the clear names %v, want the previous holder by their LID alone", party)
	}
	if got := onRecord(t, session); !slices.Equal(got, []store.NamedContact{{Phone: phone.User, LID: newLID.User}}) {
		t.Errorf("on record after: %v, want the new holder alone", got)
	}
}

// A clear queued behind a book that already clears the person is in the book, the way a
// queued name the book shows is: it goes out once, dated when it was learned.
func TestABookTakesInAQueuedClearOfSomebodyItClears(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	var clock atomic.Int64
	clock.Store(1_000)
	session.wallClock = func() time.Time { return time.UnixMilli(clock.Load()) }
	drain(t, session)
	renameOnThePhone(t, session, "5511999990101", "Ana")
	contactUpdates(t, session)
	drain(t, session)

	renameOnThePhone(t, session, "5511999990103", "Carla")
	held := next(t, session) // the worker waits here while the rest queues behind it
	session.handle(&waEvents.AppStateSyncComplete{Name: appstate.WAPatchCriticalUnblockLow})
	clock.Store(2_000)
	renameOnThePhone(t, session, "5511999990101", "")
	held.Settle(nil)

	book := next(t, session)
	if book.At != 2_000 {
		t.Errorf("the book is dated %d, want the clear it took in at 2000", book.At)
	}
	if said := entriesFor(decodeContacts(t, book.Payload), "5511999990101", ""); len(said) != 1 || said[0] != "" {
		t.Errorf("the book said %v about her, want one null", said)
	}
	book.Settle(nil)
	quiet(t, session, "the clear the book took in was published on its own too")
}

func named(phone, lid, name string) contactUpdate {
	update := contactUpdate{Party: protocol.Party{Phone: phone, LID: lid}}
	if name != "" {
		update.SavedName = &name
	}
	return update
}

// A person whose number and LID the book gives to two other people cannot be named by a
// clear that is only about them, and gets none: an entry has to name somebody.
func TestABookDoesNotClearSomebodyItCannotName(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	drain(t, session)
	if err := session.store.PutNamed(t.Context(), session.pairedAccount(), nil,
		[]store.NamedContact{{Phone: "5511999990101", LID: "201"}}); err != nil {
		t.Fatalf("PutNamed: %v", err)
	}
	knownPair(t, session, phoneJID("5511999990101"), waTypes.NewJID("202", waTypes.HiddenUserServer))
	knownPair(t, session, phoneJID("5511999990103"), waTypes.NewJID("201", waTypes.HiddenUserServer))
	drain(t, session)
	saveContact(t, session, "5511999990101", "", "Bia")
	saveContact(t, session, "5511999990103", "", "Carla")

	for _, contact := range fullSync(t, session) {
		if contact["saved_name"] == nil {
			t.Errorf("the book cleared %v", contact["party"])
		}
	}
}

// A name the stream took that the record would not take is kept, the same as one whose
// record could not be read: the store refusing the write is the other half of it.
func TestAChangeTheRecordRefusesIsKept(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	drain(t, session)
	renameOnThePhone(t, session, "5511999990101", "Ana")
	held := next(t, session)
	session.store.Drop()
	held.Settle(nil)
	drain(t, session)
	assertKept(t, session, "the rename")
}

// And a batch of a book, which keeps the whole book.
func TestABookTheRecordRefusesIsKept(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	drain(t, session)
	saveContact(t, session, "5511999990102", "", "Bruno")
	session.handle(&waEvents.AppStateSyncComplete{Name: appstate.WAPatchCriticalUnblockLow})
	held := next(t, session)
	session.store.Drop()
	held.Settle(nil)
	drain(t, session)
	assertKept(t, session, "the book")
}
