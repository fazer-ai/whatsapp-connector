package whatsmeow

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	wm "go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/appstate"
	waSyncAction "go.mau.fi/whatsmeow/proto/waSyncAction"
	waStore "go.mau.fi/whatsmeow/store"
	waTypes "go.mau.fi/whatsmeow/types"
	waEvents "go.mau.fi/whatsmeow/types/events"

	"github.com/rs/zerolog"
	"google.golang.org/protobuf/proto"

	"github.com/fazer-ai/whatsapp-connector/internal/protocol"
	"github.com/fazer-ai/whatsapp-connector/internal/store"
)

// snapshotTaken is the version whatsmeow writes when it applies the phone's snapshot of
// the address book on this device.
func snapshotTaken(t *testing.T, session *Session) {
	t.Helper()
	if err := session.current().Store.AppState.PutAppStateVersion(t.Context(), string(appstate.WAPatchCriticalUnblockLow), 1, [128]byte{}); err != nil {
		t.Fatalf("store the address book's version: %v", err)
	}
}

// bookSynced is the snapshot landing, then the event whatsmeow sends after it.
func bookSynced(t *testing.T, session *Session) {
	t.Helper()
	snapshotTaken(t, session)
	session.handle(&waEvents.AppStateSyncComplete{Name: appstate.WAPatchCriticalUnblockLow})
}

// fullSync has the phone resend the book and reads what the session publishes for it,
// settled as published, then waits for the worker to finish writing down what went out.
func fullSync(t *testing.T, session *Session) []map[string]any {
	t.Helper()
	bookSynced(t, session)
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

// A clear the stream refused told the client nothing, so the person stays on record: the
// clear is kept for the next connection, and a book before it still clears them.
func TestARefusedClearStaysOnRecord(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	drain(t, session)
	renameOnThePhone(t, session, "5511999990101", "Ana")
	contactUpdates(t, session)
	drain(t, session)
	renameOnThePhone(t, session, "5511999990101", "")
	settledUpdates(t, session, errors.New("the stream is down"))
	drain(t, session)
	if people := onRecord(t, session); !slices.Equal(people, []store.NamedContact{{Phone: "5511999990101"}}) {
		t.Fatalf("on record after a refused clear: %v, want her still there", people)
	}
}

// A clear the claim turned away, because the session moved on while it waited, reached no
// client: it is settled without being sent, and the person stays on record.
func TestAClearTheClaimTurnsAwayStaysOnRecord(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	drain(t, session)
	renameOnThePhone(t, session, "5511999990101", "Ana")
	contactUpdates(t, session)
	drain(t, session)
	renameOnThePhone(t, session, "5511999990101", "")
	emission := next(t, session)
	session.aliases.forget()
	if emission.Claim == nil || emission.Claim() {
		t.Fatal("the claim took a clear from before the session moved on")
	}
	emission.Settle(nil)
	drain(t, session)
	if people := onRecord(t, session); !slices.Equal(people, []store.NamedContact{{Phone: "5511999990101"}}) {
		t.Fatalf("on record after a clear nobody was sent: %v, want her still there", people)
	}
}

// A name goes on record before the publish that shows it, so a process that stops between
// the stream taking it and anything after still has it on record.
func TestANameIsOnRecordBeforeItIsPublished(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	drain(t, session)
	renameOnThePhone(t, session, "5511999990101", "Ana")
	emission := next(t, session)
	people, err := session.store.Named(t.Context(), session.pairedAccount())
	if err != nil {
		t.Fatalf("Named: %v", err)
	}
	if !slices.Equal(people, []store.NamedContact{{Phone: "5511999990101"}}) {
		t.Errorf("on record while the name is in flight: %v, want her already there", people)
	}
	emission.Settle(nil)
	drain(t, session)
}

// A device that has not taken the phone's snapshot yet has an empty contact table, and the
// book read from it says nothing about who is gone: no name the client has is cleared.
func TestABookBeforeTheSnapshotClearsNothing(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	drain(t, session)
	if err := session.store.PutNamed(t.Context(), session.pairedAccount(), nil,
		[]store.NamedContact{{Phone: "5511999990101"}, {LID: "201"}}); err != nil {
		t.Fatalf("PutNamed: %v", err)
	}
	saveContact(t, session, "5511999990102", "", "Bruno")
	session.handle(&waEvents.AppStateSyncComplete{Name: appstate.WAPatchCriticalUnblockLow})
	for _, contact := range contactUpdates(t, session) {
		if contact["saved_name"] == nil {
			t.Errorf("a book before the snapshot cleared %v", contact["party"])
		}
	}
	drain(t, session)
	if people := onRecord(t, session); len(people) != 3 {
		t.Errorf("on record after: %v, want the two from before and Bruno", people)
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
	snapshotTaken(t, first)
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

// Pairing another account on the session leaves the last one's names behind: the book of
// the next account's device has nothing of theirs to clear, goes on the next account's
// record, and the last one's record stays as it was.
func TestAnotherAccountsBookDoesNotClearTheLastOnesNames(t *testing.T) {
	t.Parallel()

	session, container := newTestSession(t, "5511999990001")
	drain(t, session)
	renameOnThePhone(t, session, "5511999990101", "Ana")
	contactUpdates(t, session)
	drain(t, session)

	previous := session.current().Store
	next := waTypes.JID{User: "5511999990009", Device: 13, Server: waTypes.DefaultUserServer}
	device := container.Devices().NewDevice()
	device.ID = &next
	device.Account = previous.Account
	if err := device.Save(t.Context()); err != nil {
		t.Fatalf("save the next account's device: %v", err)
	}
	if err := device.Contacts.PutContactName(t.Context(), phoneJID("5511999990102"), "", "Bruno"); err != nil {
		t.Fatalf("file Bruno on the next account's device: %v", err)
	}
	if err := device.AppState.PutAppStateVersion(t.Context(), string(appstate.WAPatchCriticalUnblockLow), 1, [128]byte{}); err != nil {
		t.Fatalf("store the next account's book version: %v", err)
	}
	if err := session.store.Bind(t.Context(), next); err != nil {
		t.Fatalf("Bind: %v", err)
	}
	if err := session.rebuild(t.Context()); err != nil {
		t.Fatalf("rebuild: %v", err)
	}
	if now := session.current().Store; now == previous || now.ID == nil || *now.ID != next || session.pairedAccount() != next.User {
		t.Fatalf("the session is on %v for %s, want the next account's device", now.ID, session.pairedAccount())
	}

	session.handle(&waEvents.AppStateSyncComplete{Name: appstate.WAPatchCriticalUnblockLow})
	contacts := contactUpdates(t, session)
	drain(t, session)
	if said := entriesFor(contacts, "5511999990101", ""); len(said) != 0 {
		t.Fatalf("the next account's book said %v about the last one's contact", said)
	}
	if said := entriesFor(contacts, "5511999990102", ""); len(said) != 1 || said[0] != "Bruno" {
		t.Fatalf("the next account's book said %v about its own contact, want Bruno, read from its device", said)
	}
	people, err := session.store.Named(t.Context(), next.User)
	if err != nil || !slices.Equal(people, []store.NamedContact{{Phone: "5511999990102"}}) {
		t.Fatalf("the next account's record holds %v (%v), want Bruno alone", people, err)
	}
	last, err := session.store.Named(t.Context(), "5511999990001")
	if err != nil || !slices.Equal(last, []store.NamedContact{{Phone: "5511999990101"}}) {
		t.Fatalf("the last account's record holds %v (%v), want Ana still there", last, err)
	}
}

// A publish that settles after the session paired another account went to the last
// account's client, and the next account's record does not take its names. The last
// account's record keeps the one written before the publish.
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
	if people, err := session.store.Named(t.Context(), "5511999990009"); err != nil || len(people) != 0 {
		t.Fatalf("on the record of the next account: %v (%v), want nothing", people, err)
	}
	if people, err := session.store.Named(t.Context(), "5511999990001"); err != nil || !slices.Equal(people, []store.NamedContact{{Phone: "5511999990101"}}) {
		t.Fatalf("on the record of the last account: %v (%v), want Ana, written before her publish", people, err)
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
	bookSynced(t, session)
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

// onRecordWithAna is a session whose client was shown Ana's name and whose contact table no
// longer has it, so the next book clears her.
func onRecordWithAna(t *testing.T) (*Session, *store.Container) {
	t.Helper()
	session, container := newTestSession(t, "5511999990001")
	drain(t, session)
	renameOnThePhone(t, session, "5511999990101", "Ana")
	contactUpdates(t, session)
	drain(t, session)
	emptyRow(t, session, phoneJID("5511999990101"))
	return session, container
}

// A book whose clear the claim turned away reached no client, and the person stays on
// record for the book after it.
func TestABookTheClaimTurnsAwayLeavesTheRecord(t *testing.T) {
	t.Parallel()

	session, _ := onRecordWithAna(t)
	bookSynced(t, session)
	emission := next(t, session)
	session.aliases.forget()
	if emission.Claim == nil || emission.Claim() {
		t.Fatal("the claim took a book from before the session moved on")
	}
	emission.Settle(nil)
	drain(t, session)
	if people := onRecord(t, session); !slices.Equal(people, []store.NamedContact{{Phone: "5511999990101"}}) {
		t.Fatalf("on record after a book nobody was sent: %v, want her still there", people)
	}
}

// A book whose clears the stream took and the record would not drop is kept, the same as a
// single clear.
func TestABookWhoseClearsCannotComeOffTheRecordIsKept(t *testing.T) {
	t.Parallel()

	session, container := onRecordWithAna(t)
	bookSynced(t, session)
	held := next(t, session)
	if said := entriesFor(decodeContacts(t, held.Payload), "5511999990101", ""); len(said) != 1 || said[0] != "" {
		t.Fatalf("the book said %v about her, want one null", said)
	}
	if _, err := container.DB().ExecContext(t.Context(), `DROP TABLE wac_named_contact`); err != nil {
		t.Fatalf("drop the record: %v", err)
	}
	held.Settle(nil)
	drain(t, session)
	assertKept(t, session, "the book")
}

// A book that cannot read whether the device holds the snapshot, when it is queued or
// when its turn comes, cannot tell who is gone. It waits for the next connection rather
// than going out without its clears: the first connection queues its book once, and a
// book that left without them would never be asked again.
func TestABookThatCannotReadTheSnapshotsVersionWaits(t *testing.T) {
	t.Parallel()

	session, container := onRecordWithAna(t)
	saveContact(t, session, "5511999990102", "", "Bruno")
	snapshotTaken(t, session)
	// Renamed rather than dropped: under PostgreSQL other tables hold foreign keys to it.
	if _, err := container.DB().ExecContext(t.Context(), `ALTER TABLE whatsmeow_app_state_version RENAME TO whatsmeow_app_state_version_gone`); err != nil {
		t.Fatalf("hide the versions: %v", err)
	}
	session.handle(&waEvents.AppStateSyncComplete{Name: appstate.WAPatchCriticalUnblockLow})
	drain(t, session)
	assertKept(t, session, "the book")
	if people := onRecord(t, session); !slices.Equal(people, []store.NamedContact{{Phone: "5511999990101"}}) {
		t.Errorf("on record after: %v, want her still there", people)
	}
}

// A version the queue could not read is asked again when the book's turn comes, and a
// book that gets an answer then goes out with its clears.
func TestABookAsksAgainForAVersionItCouldNotReadWhenQueued(t *testing.T) {
	t.Parallel()

	session, container := onRecordWithAna(t)
	snapshotTaken(t, session)
	renameOnThePhone(t, session, "5511999990103", "Carla")
	held := next(t, session)
	if _, err := container.DB().ExecContext(t.Context(), `ALTER TABLE whatsmeow_app_state_version RENAME TO whatsmeow_app_state_version_gone`); err != nil {
		t.Fatalf("hide the versions: %v", err)
	}
	session.handle(&waEvents.AppStateSyncComplete{Name: appstate.WAPatchCriticalUnblockLow})
	if _, err := container.DB().ExecContext(t.Context(), `ALTER TABLE whatsmeow_app_state_version_gone RENAME TO whatsmeow_app_state_version`); err != nil {
		t.Fatalf("bring the versions back: %v", err)
	}
	held.Settle(nil)

	if said := entriesFor(contactUpdates(t, session), "5511999990101", ""); len(said) != 1 || said[0] != "" {
		t.Fatalf("the book said %v about the emptied contact, want one null", said)
	}
}

// Whether the device holds the snapshot is what it held when the book was queued: a
// version stored while the book waits its turn is the snapshot landing, its contacts not
// written yet, and the book clears nobody.
func TestABookQueuedBeforeTheSnapshotClearsNobodyWhenItRunsAfter(t *testing.T) {
	t.Parallel()

	session, _ := onRecordWithAna(t)
	renameOnThePhone(t, session, "5511999990103", "Carla")
	held := next(t, session)
	session.handle(&waEvents.AppStateSyncComplete{Name: appstate.WAPatchCriticalUnblockLow})
	snapshotTaken(t, session) // while the book waits
	held.Settle(nil)

	for _, contact := range contactUpdates(t, session) {
		if contact["saved_name"] == nil {
			t.Errorf("a book queued before the snapshot cleared %v", contact["party"])
		}
	}
}

// A person on two rows, by the LID alone and by both addresses, as a publish that stopped
// between its add and its drop leaves them, is in a book that names them by the number:
// the book names them and clears nobody.
func TestAPersonOnTwoRowsIsInABookThatNamesEitherRow(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	drain(t, session)
	if err := session.store.PutNamed(t.Context(), session.pairedAccount(), nil,
		[]store.NamedContact{{LID: "201"}, {Phone: "5511999990101", LID: "201"}}); err != nil {
		t.Fatalf("PutNamed: %v", err)
	}
	saveContact(t, session, "5511999990101", "", "Ana")
	for _, contact := range fullSync(t, session) {
		if contact["saved_name"] == nil {
			t.Errorf("the book cleared %v, who it names", contact["party"])
		}
	}
}

// A name that cannot go on record is not published, and is kept to try again: a name the
// client was shown that the record does not have is one nothing could clear later.
func TestAChangeThatCannotGoOnRecordIsKept(t *testing.T) {
	t.Parallel()

	session, container := newTestSession(t, "5511999990001")
	drain(t, session)
	if _, err := container.DB().ExecContext(t.Context(), `DROP TABLE wac_named_contact`); err != nil {
		t.Fatalf("drop the record: %v", err)
	}
	renameOnThePhone(t, session, "5511999990101", "Ana")
	drain(t, session)
	assertKept(t, session, "the rename")
}

// A clear the stream took that cannot come off the record is kept too: published again, it
// costs the client a repeat, and left on record it costs nothing but a later null.
func TestAClearThatCannotComeOffTheRecordIsKept(t *testing.T) {
	t.Parallel()

	session, container := newTestSession(t, "5511999990001")
	drain(t, session)
	renameOnThePhone(t, session, "5511999990101", "Ana")
	contactUpdates(t, session)
	drain(t, session)
	renameOnThePhone(t, session, "5511999990101", "")
	held := next(t, session)
	if _, err := container.DB().ExecContext(t.Context(), `DROP TABLE wac_named_contact`); err != nil {
		t.Fatalf("drop the record: %v", err)
	}
	held.Settle(nil)
	drain(t, session)
	assertKept(t, session, "the clear")
}

// A book larger than a batch puts each batch on record before it is sent, so one that stops
// partway leaves on record no less than the client was shown.
func TestABookThatStopsPartwayRecordsWhatWentOut(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	drain(t, session)
	for i := range addressBookBatch + 10 {
		saveContact(t, session, fmt.Sprintf("55119%07d", i), "", fmt.Sprintf("Pessoa %d", i))
	}
	bookSynced(t, session)
	contactUpdates(t, session)
	settledUpdates(t, session, errors.New("the stream is down"))
	drain(t, session)
	if people := onRecord(t, session); len(people) != addressBookBatch+10 {
		t.Fatalf("on record: %d people, want the %d of both batches, the one that went out and the one on its way", len(people), addressBookBatch+10)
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
		{"a name by a number two people on record share changes neither",
			[]store.NamedContact{{Phone: "5511999990101", LID: "200"}, {Phone: "5511999990101", LID: "202"}},
			[]contactUpdate{named("5511999990101", "", "Bia")},
			[]store.NamedContact{{Phone: "5511999990101", LID: "200"}, {Phone: "5511999990101", LID: "202"}}},
		{"a clear by a number two people on record share takes neither off",
			[]store.NamedContact{{Phone: "5511999990101", LID: "200"}, {Phone: "5511999990101", LID: "202"}},
			[]contactUpdate{named("5511999990101", "", "")},
			[]store.NamedContact{{Phone: "5511999990101", LID: "200"}, {Phone: "5511999990101", LID: "202"}}},
		{"a person taken off is not matched by a later entry",
			[]store.NamedContact{{Phone: "5511999990101", LID: "200"}},
			[]contactUpdate{named("", "200", ""), named("5511999990101", "", "Bia")},
			[]store.NamedContact{{Phone: "5511999990101"}}},
		{"a row by the number and one by the number and LID are one person, cleared at once",
			[]store.NamedContact{{Phone: "5511999990101"}, {Phone: "5511999990101", LID: "200"}},
			[]contactUpdate{named("5511999990101", "", "")}, nil},
		{"and named again they merge into one row",
			[]store.NamedContact{{Phone: "5511999990101"}, {Phone: "5511999990101", LID: "200"}},
			[]contactUpdate{named("5511999990101", "", "Ana")},
			[]store.NamedContact{{Phone: "5511999990101", LID: "200"}}},
		{"a later entry that names one of them settles it",
			[]store.NamedContact{{Phone: "5511999990101", LID: "200"}, {Phone: "5511999990101", LID: "202"}},
			[]contactUpdate{named("5511999990101", "", "Bia"), named("", "200", "")},
			[]store.NamedContact{{Phone: "5511999990101", LID: "202"}}},
	}
	for _, c := range cases {
		record := newNamedRecord(c.record)
		drop, add := record.apply(c.entries)
		got := slices.Collect(maps.Keys(record.rows))
		sortNamed(got)
		if !slices.Equal(got, c.want) {
			t.Errorf("%s: record after %v, want %v", c.name, got, c.want)
		}
		// What the write drops and adds takes the stored record to the same place.
		stored := map[store.NamedContact]bool{}
		for _, row := range c.record {
			stored[row] = true
		}
		for _, row := range drop {
			delete(stored, row)
		}
		for _, row := range add {
			stored[row] = true
		}
		written := slices.Collect(maps.Keys(stored))
		sortNamed(written)
		if !slices.Equal(written, c.want) {
			t.Errorf("%s: the write drops %v and adds %v, which leaves %v, want %v", c.name, drop, add, written, c.want)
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

// A number this account has since seen paired with another LID has changed hands even
// when its new holder is not in the book: the clear of the one who left names them by
// their LID alone, and does not tell the client the number is theirs again.
func TestABookClearsANumbersPreviousHolderTheBookDoesNotName(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	drain(t, session)
	if err := session.store.PutNamed(t.Context(), session.pairedAccount(), nil,
		[]store.NamedContact{{Phone: "5511999990101", LID: "201"}}); err != nil {
		t.Fatalf("PutNamed: %v", err)
	}
	knownPair(t, session, phoneJID("5511999990101"), waTypes.NewJID("202", waTypes.HiddenUserServer))
	drain(t, session)
	saveContact(t, session, "5511999990102", "", "Bruno")

	var cleared []map[string]any
	for _, contact := range fullSync(t, session) {
		if contact["saved_name"] == nil {
			cleared = append(cleared, contact)
		}
	}
	if len(cleared) != 1 {
		t.Fatalf("the book cleared %v, want the previous holder once", cleared)
	}
	if party, _ := cleared[0]["party"].(map[string]any); party["lid"] != "201" || party["phone"] != nil {
		t.Errorf("the clear names %v, want the previous holder by their LID alone", party)
	}
}

// Whether the device holds the snapshot is read before the book, so a snapshot that lands
// while the book is read is never taken for the one the book came from.
func TestABookAsksForTheSnapshotBeforeReadingTheBook(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	drain(t, session)
	saveContact(t, session, "5511999990102", "", "Bruno")
	snapshotTaken(t, session)
	var order []string
	var mu sync.Mutex
	note := func(what string) { mu.Lock(); order = append(order, what); mu.Unlock() }
	client := session.current()
	client.Store.AppState = &orderedAppState{AppStateStore: client.Store.AppState, note: note}
	client.Store.Contacts = &orderedContacts{ContactStore: client.Store.Contacts, note: note}
	session.handle(&waEvents.AppStateSyncComplete{Name: appstate.WAPatchCriticalUnblockLow})
	contactUpdates(t, session)
	drain(t, session)
	version, book := slices.Index(order, "version"), slices.Index(order, "book")
	if version < 0 || book < 0 || slices.Contains(order[book:], "version") {
		t.Errorf("the store was read in the order %v, want the snapshot's version before the book, and not after", order)
	}
}

type orderedAppState struct {
	waStore.AppStateStore
	note func(string)
}

func (o *orderedAppState) GetAppStateVersion(ctx context.Context, name string) (version uint64, hash [128]byte, err error) {
	o.note("version")
	return o.AppStateStore.GetAppStateVersion(ctx, name)
}

type orderedContacts struct {
	waStore.ContactStore
	note func(string)
}

func (o *orderedContacts) GetAllContacts(ctx context.Context) (map[waTypes.JID]waTypes.ContactInfo, error) {
	o.note("book")
	return o.ContactStore.GetAllContacts(ctx)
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
	bookSynced(t, session)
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

// The phone's snapshot reaches the contact table through whatsmeow's bulk write, not one
// row at a time: a contact emptied there and a contact it leaves out come back the same
// way, and the book clears the one the client was shown with a name.
func TestABookClearsAContactTheSnapshotEmptied(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	drain(t, session)
	renameOnThePhone(t, session, "5511999990101", "Ana")
	contactUpdates(t, session)
	drain(t, session)

	if err := session.current().Store.Contacts.PutAllContactNames(t.Context(), []waStore.ContactEntry{
		{JID: phoneJID("5511999990101")},
		{JID: phoneJID("5511999990102"), FullName: "Bruno"},
	}); err != nil {
		t.Fatalf("PutAllContactNames: %v", err)
	}
	contacts := fullSync(t, session)
	if said := entriesFor(contacts, "5511999990101", ""); len(said) != 1 || said[0] != "" {
		t.Fatalf("the book said %v about the contact the snapshot emptied, want one null", said)
	}
	if said := entriesFor(contacts, "5511999990102", ""); len(said) != 1 || said[0] != "Bruno" {
		t.Fatalf("the book said %v about Bruno", said)
	}
	if got := onRecord(t, session); !slices.Equal(got, []store.NamedContact{{Phone: "5511999990102"}}) {
		t.Errorf("on record after: %v, want Bruno alone", got)
	}
}

// A name the stream took that the record would not take is kept, the same as one whose
// record could not be read: the store refusing the write is the other half of it.
func TestAChangeTheRecordRefusesIsKept(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	drain(t, session)
	saveContact(t, session, "5511999990101", "", "Ana")
	session.store.Drop()
	session.handle(&waEvents.Contact{JID: phoneJID("5511999990101"), Action: &waSyncAction.ContactAction{FullName: proto.String("Ana")}})
	drain(t, session)
	assertKept(t, session, "the rename")
}

// And a batch of a book, which keeps the whole book.
func TestABookTheRecordRefusesIsKept(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	drain(t, session)
	saveContact(t, session, "5511999990102", "", "Bruno")
	snapshotTaken(t, session)
	session.store.Drop()
	session.handle(&waEvents.AppStateSyncComplete{Name: appstate.WAPatchCriticalUnblockLow})
	drain(t, session)
	assertKept(t, session, "the book")
}

// A store wrapped around nothing, the way a logout leaves the device it rebuilds.
type emptyAppState struct{ waStore.AppStateStore }

func (emptyAppState) GetAppStateVersion(context.Context, string) (version uint64, hash [128]byte, err error) {
	panic("read the app state of a device with no store behind it")
}

// A logout rebuilds the client with an unpaired device whose stores are wrapped around
// nothing, so whether the device holds the snapshot is not asked of it: the answer is no,
// and the connector does not go down asking.
func TestADeviceWithNoStoreHoldsNoSnapshot(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	drain(t, session)
	session.mu.Lock()
	session.storeReadable = false
	session.client.Store.AppState = emptyAppState{}
	session.mu.Unlock()
	if session.snapshotNow() != snapshotAbsent {
		t.Error("a device with no store behind it holds the snapshot")
	}
}

// A person on record by the number alone and by the number with their LID, the number
// since handed to somebody the book names with another LID. The row by the number alone
// matches the new holder, and it does not make the previous holder's row theirs: the
// previous holder is cleared by their LID.
func TestARowByTheNumberAloneDoesNotKeepTheNumbersPreviousHolder(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	drain(t, session)
	if err := session.store.PutNamed(t.Context(), session.pairedAccount(), nil,
		[]store.NamedContact{{Phone: "5511999990101"}, {Phone: "5511999990101", LID: "201"}}); err != nil {
		t.Fatalf("PutNamed: %v", err)
	}
	looking, done := session.looking()
	session.aliases.observe(looking, phoneJID("5511999990101"), waTypes.NewJID("202", waTypes.HiddenUserServer))
	done()
	saveContact(t, session, "5511999990101", "", "Bia")
	if said := entriesFor(fullSync(t, session), "", "201"); len(said) != 1 || said[0] != "" {
		t.Fatalf("the book said %v about the previous holder, want one null by their LID", said)
	}
}

// One LID on record with two numbers, rows that never merge. The book that no longer has
// them clears the LID once, and both rows come off the record, so the next book does not
// clear them again.
func TestALIDOnRecordWithTwoNumbersIsClearedOnceAndForAll(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	drain(t, session)
	if err := session.store.PutNamed(t.Context(), session.pairedAccount(), nil,
		[]store.NamedContact{{Phone: "5511999990101", LID: "201"}, {Phone: "5511999990105", LID: "201"}}); err != nil {
		t.Fatalf("PutNamed: %v", err)
	}
	saveContact(t, session, "5511999990102", "", "Bruno")
	if said := entriesFor(fullSync(t, session), "", "201"); len(said) != 1 || said[0] != "" {
		t.Fatalf("the book said %v about the LID, want one null", said)
	}
	if people := onRecord(t, session); slices.ContainsFunc(people, func(p store.NamedContact) bool { return p.LID == "201" }) {
		t.Fatalf("on record after the clear: %v, want neither row of the LID", people)
	}
	if said := entriesFor(fullSync(t, session), "", "201"); len(said) != 0 {
		t.Fatalf("the next book said %v about the LID, want nothing", said)
	}
}

// A version the queue could not read is asked again before the book is read, not after:
// a snapshot that lands between the two would otherwise be taken for one the table already
// held when it was read empty.
func TestABookAsksAgainForTheVersionBeforeReadingTheBook(t *testing.T) {
	t.Parallel()

	session, container := newTestSession(t, "5511999990001")
	drain(t, session)
	saveContact(t, session, "5511999990102", "", "Bruno")
	snapshotTaken(t, session)
	renameOnThePhone(t, session, "5511999990103", "Carla")
	held := next(t, session)
	if _, err := container.DB().ExecContext(t.Context(), `ALTER TABLE whatsmeow_app_state_version RENAME TO whatsmeow_app_state_version_gone`); err != nil {
		t.Fatalf("hide the versions: %v", err)
	}
	session.handle(&waEvents.AppStateSyncComplete{Name: appstate.WAPatchCriticalUnblockLow}) // queued unknown
	if _, err := container.DB().ExecContext(t.Context(), `ALTER TABLE whatsmeow_app_state_version_gone RENAME TO whatsmeow_app_state_version`); err != nil {
		t.Fatalf("bring the versions back: %v", err)
	}
	var order []string
	var mu sync.Mutex
	note := func(what string) { mu.Lock(); order = append(order, what); mu.Unlock() }
	client := session.current()
	client.Store.AppState = &orderedAppState{AppStateStore: client.Store.AppState, note: note}
	client.Store.Contacts = &orderedContacts{ContactStore: client.Store.Contacts, note: note}
	held.Settle(nil)
	contactUpdates(t, session)
	drain(t, session)

	mu.Lock()
	defer mu.Unlock()
	version, book := slices.Index(order, "version"), slices.Index(order, "book")
	if version < 0 || book < 0 || version > book {
		t.Errorf("the store was read in the order %v, want the version asked again before the book", order)
	}
}

// A person on record twice by one LID, under the number they had and the one they have,
// keeps their name when the book names them by the number they have alone: the row of the
// old number finds no entry, and a clear of the LID would take back what the book gives.
func TestALIDOnRecordWithTwoNumbersKeepsItsNameWhenTheBookNamesOne(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	drain(t, session)
	if err := session.store.PutNamed(t.Context(), session.pairedAccount(), nil,
		[]store.NamedContact{{Phone: "5511999990101", LID: "201"}, {Phone: "5511999990105", LID: "201"}}); err != nil {
		t.Fatalf("PutNamed: %v", err)
	}
	saveContact(t, session, "5511999990105", "", "Ana")
	contacts := fullSync(t, session)
	if said := entriesFor(contacts, "", "201"); len(said) != 0 {
		t.Fatalf("the book said %v about the LID, want nothing", said)
	}
	if said := entriesFor(contacts, "5511999990105", ""); len(said) != 1 || said[0] != "Ana" {
		t.Fatalf("the book said %v about her number, want Ana", said)
	}
}

// A record the store cannot read keeps the book for the next connection: a book that went
// out without it would leave standing every name it should clear.
func TestABookThatCannotReadTheRecordWaits(t *testing.T) {
	t.Parallel()

	session, container := onRecordWithAna(t)
	snapshotTaken(t, session)
	if _, err := container.DB().ExecContext(t.Context(), `ALTER TABLE wac_named_contact RENAME TO wac_named_contact_gone`); err != nil {
		t.Fatalf("hide the record: %v", err)
	}
	session.handle(&waEvents.AppStateSyncComplete{Name: appstate.WAPatchCriticalUnblockLow})
	drain(t, session)
	assertKept(t, session, "the book")
	if _, err := container.DB().ExecContext(t.Context(), `ALTER TABLE wac_named_contact_gone RENAME TO wac_named_contact`); err != nil {
		t.Fatalf("bring the record back: %v", err)
	}
	if people := onRecord(t, session); !slices.Equal(people, []store.NamedContact{{Phone: "5511999990101"}}) {
		t.Errorf("on record after: %v, want her still there", people)
	}
}

// A clear that settles after the session paired another account went to the last
// account's client, and the book is done: the next account has nothing to catch up with.
func TestABookWhoseClearSettlesAfterAnotherAccountIsDone(t *testing.T) {
	t.Parallel()

	session, _ := onRecordWithAna(t)
	bookSynced(t, session)
	emission := next(t, session)
	if said := entriesFor(decodeContacts(t, emission.Payload), "5511999990101", ""); len(said) != 1 || said[0] != "" {
		t.Fatalf("the book said %v about the emptied contact, want one null", said)
	}
	other := waTypes.JID{User: "5511999990009", Device: 13, Server: waTypes.DefaultUserServer}
	if err := session.store.Bind(t.Context(), other); err != nil {
		t.Fatalf("Bind: %v", err)
	}
	emission.Settle(nil)
	drain(t, session)
	session.contacts.mu.Lock()
	left := len(session.contacts.jobs)
	session.contacts.mu.Unlock()
	if left != 0 {
		t.Errorf("the book left %d jobs to try again, for a record that is not this account's any more", left)
	}
}
