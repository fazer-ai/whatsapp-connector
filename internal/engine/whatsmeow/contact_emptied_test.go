package whatsmeow

import (
	"errors"
	"testing"

	wm "go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/appstate"
	waTypes "go.mau.fi/whatsmeow/types"
	waEvents "go.mau.fi/whatsmeow/types/events"

	"github.com/rs/zerolog"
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
	if people, err := session.store.NamedContacts(t.Context()); err != nil || len(people) != 0 {
		t.Fatalf("on record after a refused publish: %v (%v)", people, err)
	}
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

	next, err := waTypes.ParseJID("5511999990009:13@" + waTypes.DefaultUserServer)
	if err != nil {
		t.Fatalf("ParseJID: %v", err)
	}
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

// A publish that settles after the account changed was for the last account, and the
// next one's record does not take its names.
func TestAPublishForTheLastAccountIsNotRecordedForTheNext(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	drain(t, session)
	renameOnThePhone(t, session, "5511999990101", "Ana")
	held := next(t, session)
	session.aliases.forget()
	held.Settle(nil)
	drain(t, session)
	if people, err := session.store.NamedContacts(t.Context()); err != nil || len(people) != 0 {
		t.Fatalf("on record for the next account: %v (%v)", people, err)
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
// would leave them standing: it waits for the next connection instead.
func TestABookWaitsWhenTheRecordCannotBeRead(t *testing.T) {
	t.Parallel()

	session, container := newTestSession(t, "5511999990001")
	drain(t, session)
	if _, err := container.DB().ExecContext(t.Context(), `DROP TABLE wac_named_contact`); err != nil {
		t.Fatalf("drop the record: %v", err)
	}
	saveContact(t, session, "5511999990102", "", "Bruno")
	session.handle(&waEvents.AppStateSyncComplete{Name: appstate.WAPatchCriticalUnblockLow})
	quiet(t, session, "a book went out without the record of what was named")
}
