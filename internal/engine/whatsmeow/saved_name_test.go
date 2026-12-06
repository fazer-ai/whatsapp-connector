package whatsmeow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"
	wm "go.mau.fi/whatsmeow"

	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/proto/waSyncAction"
	waStore "go.mau.fi/whatsmeow/store"
	waTypes "go.mau.fi/whatsmeow/types"
	waEvents "go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"

	"github.com/fazer-ai/whatsapp-connector/internal/engine"
	"github.com/fazer-ai/whatsapp-connector/internal/protocol"
)

// saveContact files a name in the paired phone's address book the way an app-state sync
// does.
func saveContact(t *testing.T, session *Session, phone, first, full string) {
	t.Helper()
	jid := waTypes.NewJID(phone, waTypes.DefaultUserServer)
	if err := session.current().Store.Contacts.PutContactName(t.Context(), jid, first, full); err != nil {
		t.Fatalf("file the contact %s: %v", phone, err)
	}
}

// The business sees its customers under the names it saved them as on the phone, and the
// agent should too (#433). The full name is what the phone shows, and the first name is
// what is left when the contact was saved with only that.
func TestTheSenderCarriesTheNameTheAddressBookHasForThem(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name, phone, first, full string
		want                     string
	}{
		{name: "a full name", phone: "5511999990101", first: "Ana", full: "Ana da Silva", want: "Ana da Silva"},
		{name: "only a first name", phone: "5511999990102", first: "Bia", want: "Bia"},
		{name: "not in the address book", phone: "5511999990103"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			session, _ := newTestSession(t, "5511999990001")
			if tc.first != "" || tc.full != "" {
				saveContact(t, session, tc.phone, tc.first, tc.full)
			}
			event := textMessage("3EB0SAVED", "oi")
			sender := waTypes.NewJID(tc.phone, waTypes.DefaultUserServer)
			event.Info.Chat, event.Info.Sender = sender, sender

			emission := publishedBy(t, session, event)
			validateAgainstContract(t, "event_message_received", emission.Payload)
			message, _ := decode(t, emission.Payload)["message"].(map[string]any)
			from, _ := message["sender"].(map[string]any)
			saved, present := from["saved_name"]
			switch {
			case tc.want == "" && present:
				t.Errorf("a sender the address book does not have carries saved_name %v", saved)
			case tc.want != "" && saved != tc.want:
				t.Errorf("saved_name is %v, want %q", saved, tc.want)
			}
			if from["push_name"] != "Alice" {
				t.Errorf("push_name is %v, want the name on the message, untouched", from["push_name"])
			}
		})
	}
}

// contact.resolve is how a client names somebody nothing has arrived from yet, so the
// address book's name belongs in its answer too.
func TestAResolveCarriesTheNameTheAddressBookHasForThem(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	saveContact(t, session, "5511999990101", "Ana", "Ana da Silva")

	result, err := session.Execute(t.Context(), resolveCommand(t, `{"party":{"kind":"phone","id":"5511999990101"}}`))
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if party := resolved(t, result); party["saved_name"] != "Ana da Silva" {
		t.Errorf("the resolve answered %v, want saved_name from the address book", party)
	}

	result, err = session.Execute(t.Context(), resolveCommand(t, `{"party":{"kind":"phone","id":"5511999990103"}}`))
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if party := resolved(t, result); party["saved_name"] != nil {
		t.Errorf("a contact the address book does not have was answered with %v", party)
	}
}

// contactUpdates reads one contact.updated, holds it to the contract and settles it as
// published, which is what lets the session send the next one.
func contactUpdates(t *testing.T, session *Session) []map[string]any {
	t.Helper()
	return settledUpdates(t, session, nil)
}

// settledUpdates is contactUpdates with the publish's outcome chosen by the test.
func settledUpdates(t *testing.T, session *Session, outcome error) []map[string]any {
	t.Helper()
	emission := next(t, session)
	if emission.Type != protocol.EventContactUpdated {
		t.Fatalf("published %q, want %q", emission.Type, protocol.EventContactUpdated)
	}
	var shape any
	if err := json.Unmarshal(emission.Payload, &shape); err != nil {
		t.Fatalf("unmarshal the payload: %v", err)
	}
	if err := contractShape(t, "event_contact_updated").Validate(shape); err != nil {
		t.Fatalf("contact.updated does not validate against the contract: %v", err)
	}
	if emission.Settle == nil {
		t.Fatal("contact.updated went out with nobody waiting to hear whether it was published")
	}
	emission.Settle(outcome)
	payload := decode(t, emission.Payload)
	listed, _ := payload["contacts"].([]any)
	contacts := make([]map[string]any, 0, len(listed))
	for _, one := range listed {
		contact, _ := one.(map[string]any)
		contacts = append(contacts, contact)
	}
	return contacts
}

// A contact saved or renamed on the phone while nothing arrives from them is still news:
// the client renames the conversation without waiting for a message (#433).
func TestARenameOnThePhoneIsPublishedWithoutAMessage(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	drain(t, session)
	jid := waTypes.NewJID("5511999990101", waTypes.DefaultUserServer)
	for _, name := range []string{"Ana da Silva", "Ana Compras"} {
		saveContact(t, session, jid.User, "Ana", name)
		session.handle(&waEvents.Contact{JID: jid, Action: &waSyncAction.ContactAction{
			FirstName: proto.String("Ana"), FullName: proto.String(name),
		}})
		contacts := contactUpdates(t, session)
		if len(contacts) != 1 {
			t.Fatalf("one rename published %d contacts, want one", len(contacts))
		}
		party, _ := contacts[0]["party"].(map[string]any)
		if party["phone"] != jid.User || contacts[0]["saved_name"] != name {
			t.Errorf("the rename to %q was published as %v", name, contacts[0])
		}
	}
}

// A contact taken out of the address book is said so, with an explicit null: a client
// that only ever heard names would keep showing the old one.
func TestAContactRemovedFromThePhoneIsPublishedWithNoName(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	drain(t, session)
	jid := waTypes.NewJID("5511999990101", waTypes.DefaultUserServer)
	session.handle(&waEvents.Contact{JID: jid})

	contacts := contactUpdates(t, session)
	if len(contacts) != 1 {
		t.Fatalf("one removal published %d contacts, want one", len(contacts))
	}
	saved, present := contacts[0]["saved_name"]
	if !present || saved != nil {
		t.Errorf("the removal was published as %v, want saved_name null", contacts[0])
	}
}

// The other namespace rides on the action when the phone has it, and the party names both.
func TestARenameNamesBothAddressesTheActionCarries(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	drain(t, session)
	saveContact(t, session, "5511999990103", "", "Carla")
	session.handle(&waEvents.Contact{
		JID: waTypes.NewJID("5511999990103", waTypes.DefaultUserServer),
		Action: &waSyncAction.ContactAction{
			FullName: proto.String("Carla"),
			LidJID:   proto.String("902003@lid"),
		},
	})
	contacts := contactUpdates(t, session)
	party, _ := contacts[0]["party"].(map[string]any)
	if party["phone"] != "5511999990103" || party["lid"] != "902003" {
		t.Errorf("the party is %v, want both addresses", party)
	}
}

// At pairing the whole address book arrives at once, and whatsmeow files it without an
// event per contact. The session publishes it in a few frames rather than one per contact,
// and no contact is lost on the way (#433).
func TestTheAddressBookOfAFullSyncIsPublishedInBatches(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	drain(t, session)
	want := map[string]string{}
	var entries []waStore.ContactEntry
	// One past a full batch, so the last one is a partial batch of one.
	const saved = addressBookBatch + 1
	for i := 1; i <= saved; i++ {
		phone := fmt.Sprintf("551199999%04d", 200+i)
		want[phone] = fmt.Sprintf("Agenda %03d", i)
		entries = append(entries, waStore.ContactEntry{
			JID: waTypes.NewJID(phone, waTypes.DefaultUserServer), FullName: want[phone],
		})
	}
	// A row with only a push name is somebody this account met, not somebody it saved.
	if _, _, err := session.current().Store.Contacts.PutPushName(t.Context(),
		waTypes.NewJID("5511999990999", waTypes.DefaultUserServer), "Desconhecido"); err != nil {
		t.Fatalf("file a push name: %v", err)
	}
	if err := session.current().Store.Contacts.PutAllContactNames(t.Context(), entries); err != nil {
		t.Fatalf("file the address book: %v", err)
	}
	// What a full sync would dispatch if whatsmeow were asked to: the batch below is what
	// publishes these, so each must not also go out alone.
	for _, entry := range entries[:3] {
		session.handle(&waEvents.Contact{JID: entry.JID, FromFullSync: true, Action: &waSyncAction.ContactAction{
			FullName: proto.String(entry.FullName),
		}})
	}
	// Other patches complete too, and they say nothing about the address book.
	session.handle(&waEvents.AppStateSyncComplete{Name: appstate.WAPatchRegular})
	session.handle(&waEvents.AppStateSyncComplete{Name: appstate.WAPatchCriticalUnblockLow})

	frames, biggest := 0, 0
	for len(want) > 0 {
		contacts := contactUpdates(t, session)
		frames++
		biggest = max(biggest, len(contacts))
		for _, contact := range contacts {
			party, _ := contact["party"].(map[string]any)
			phone, _ := party["phone"].(string)
			if name, expected := want[phone]; !expected || contact["saved_name"] != name {
				t.Fatalf("published %v, which is not one of the contacts saved", contact)
			}
			delete(want, phone)
		}
	}
	if frames != 2 || biggest != addressBookBatch {
		t.Errorf("%d contacts went out in %d frames of at most %d, want two batches of at most %d",
			saved, frames, biggest, addressBookBatch)
	}
	quiet(t, session, "the address book went out in its batches")
}

// A contact the phone emptied out without removing is as unnamed as one it removed.
func TestAContactLeftWithNoNameIsPublishedWithNoName(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	drain(t, session)
	saveContact(t, session, "5511999990101", "Ana", "Ana Compras")
	saveContact(t, session, "5511999990101", "", "")
	session.handle(&waEvents.Contact{
		JID:    waTypes.NewJID("5511999990101", waTypes.DefaultUserServer),
		Action: &waSyncAction.ContactAction{FirstName: proto.String(""), FullName: proto.String("")},
	})
	contacts := contactUpdates(t, session)
	if saved, present := contacts[0]["saved_name"]; !present || saved != nil {
		t.Errorf("the emptied contact was published as %v, want saved_name null", contacts[0])
	}
	if party, _ := contacts[0]["party"].(map[string]any); party["saved_name"] != nil {
		t.Errorf("the party still carries the name the store had: %v", party)
	}
}

// The address book files a contact under the number, and a message from them arrives
// under their LID: the mapping between the two is what finds the name (#433).
func TestASenderNamedByLIDFindsTheNameSavedUnderTheNumber(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	phone := waTypes.NewJID("5511999990101", waTypes.DefaultUserServer)
	lid := waTypes.NewJID("902001", waTypes.HiddenUserServer)
	saveContact(t, session, phone.User, "Ana", "Ana da Silva")
	// The pairing is one this account was shown, by a message that carried both halves:
	// a mapping it was not shown is withheld, and so is anything found through it.
	first := textMessage("3EB0SAVEDBOTH", "oi")
	first.Info.Chat, first.Info.Sender, first.Info.SenderAlt = lid, lid, phone
	publishedBy(t, session, first)

	event := textMessage("3EB0SAVEDLID", "oi")
	event.Info.Chat, event.Info.Sender = lid, lid

	emission := publishedBy(t, session, event)
	message, _ := decode(t, emission.Payload)["message"].(map[string]any)
	from, _ := message["sender"].(map[string]any)
	if from["lid"] != lid.User || from["saved_name"] != "Ana da Silva" {
		t.Errorf("the sender is %v, want the LID and the name saved under the number", from)
	}
}

// A pairing this account was never shown is withheld, and the name filed under the number
// would give it away just as well: a client handed it knows whose LID this is.
func TestANameIsNotFoundThroughAPairingThisAccountWasNotShown(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	phone := waTypes.NewJID("5511999990101", waTypes.DefaultUserServer)
	lid := waTypes.NewJID("902001", waTypes.HiddenUserServer)
	if err := session.current().Store.LIDs.PutLIDMapping(t.Context(), lid, phone); err != nil {
		t.Fatalf("PutLIDMapping: %v", err)
	}
	saveContact(t, session, phone.User, "Ana", "Ana da Silva")
	event := textMessage("3EB0SAVEDHIDDEN", "oi")
	event.Info.Chat, event.Info.Sender = lid, lid

	emission := publishedBy(t, session, event)
	message, _ := decode(t, emission.Payload)["message"].(map[string]any)
	if from, _ := message["sender"].(map[string]any); from["saved_name"] != nil || from["phone"] != nil {
		t.Errorf("the sender is %v, found through a pairing this account was not shown", from)
	}
}

// A change the stream did not take is not gone: nothing at WhatsApp sends it again, so
// the session keeps it and tries again on the next connection (#433).
func TestAContactChangeTheStreamRefusedIsPublishedOnTheNextConnection(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	drain(t, session)
	jid := waTypes.NewJID("5511999990101", waTypes.DefaultUserServer)
	saveContact(t, session, jid.User, "", "Ana Compras")
	session.handle(&waEvents.Contact{JID: jid, Action: &waSyncAction.ContactAction{FullName: proto.String("Ana Compras")}})
	settledUpdates(t, session, errors.New("the stream is down"))
	quiet(t, session, "a refused change is not retried until there is a connection to try on")

	session.handle(&waEvents.Connected{})
	for {
		emission := next(t, session)
		if emission.Type != protocol.EventContactUpdated {
			if emission.Settle != nil {
				emission.Settle(nil)
			}
			continue
		}
		contacts, _ := decode(t, emission.Payload)["contacts"].([]any)
		first, _ := contacts[0].(map[string]any)
		if first["saved_name"] != "Ana Compras" {
			t.Errorf("the retry published %v, want the change that was refused", first)
		}
		emission.Settle(nil)
		return
	}
}

// Two changes to one contact reach the stream in the order the phone made them, even
// when the first one is slow to land: the second is not handed over until the first is
// settled, so a clear cannot overtake the rename before it.
func TestContactChangesReachTheStreamInTheOrderThePhoneMadeThem(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	drain(t, session)
	jid := waTypes.NewJID("5511999990101", waTypes.DefaultUserServer)
	saveContact(t, session, jid.User, "", "Ana Compras")
	session.handle(&waEvents.Contact{JID: jid, Action: &waSyncAction.ContactAction{FullName: proto.String("Ana Compras")}})
	first := next(t, session)
	saveContact(t, session, jid.User, "", "")
	session.handle(&waEvents.Contact{JID: jid})

	quiet(t, session, "the clear was handed over before the rename was settled")
	first.Settle(nil)
	contacts := contactUpdates(t, session)
	if saved, present := contacts[0]["saved_name"]; !present || saved != nil {
		t.Errorf("the second change published %v, want the clear", contacts[0])
	}

	// Drained, the queue holds nothing: the burst does not stay reachable from an idle
	// session.
	quiet(t, session, "the queue published more than the two changes")
	session.contacts.mu.Lock()
	jobs, running := session.contacts.jobs, session.contacts.running
	session.contacts.mu.Unlock()
	if jobs != nil || running {
		t.Errorf("the drained queue still holds %v (running %v)", jobs, running)
	}
}

// A person this account knows by both addresses can be filed in the book under each, and
// the book names them once.
func TestTheAddressBookNamesAPersonFiledUnderBothAddressesOnce(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	phone := waTypes.NewJID("5511999990101", waTypes.DefaultUserServer)
	lid := waTypes.NewJID("902001", waTypes.HiddenUserServer)
	both := textMessage("3EB0SAVEDBOOK", "oi")
	both.Info.Chat, both.Info.Sender, both.Info.SenderAlt = lid, lid, phone
	publishedBy(t, session, both)
	drain(t, session)

	if err := session.current().Store.Contacts.PutAllContactNames(t.Context(), []waStore.ContactEntry{
		{JID: phone, FullName: "Ana da Silva"},
		{JID: lid, FullName: "Ana"},
	}); err != nil {
		t.Fatalf("file the address book: %v", err)
	}
	session.handle(&waEvents.AppStateSyncComplete{Name: appstate.WAPatchCriticalUnblockLow})

	contacts := contactUpdates(t, session)
	if len(contacts) != 1 || contacts[0]["saved_name"] != "Ana da Silva" {
		t.Errorf("the book published %v, want the person once, under the name filed with the number", contacts)
	}
}

// A change queued under one account and written after the session moved to another is
// dropped at the write: it names somebody in the previous account's address book.
func TestAContactChangeFromThePreviousAccountIsNotWritten(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	drain(t, session)
	saveContact(t, session, "5511999990101", "", "Ana Compras")
	session.handle(&waEvents.Contact{
		JID:    waTypes.NewJID("5511999990101", waTypes.DefaultUserServer),
		Action: &waSyncAction.ContactAction{FullName: proto.String("Ana Compras")},
	})
	emission := next(t, session)
	if emission.Claim == nil || !emission.Claim() {
		t.Fatal("a change of the current account would not be written")
	}
	session.aliases.forget()
	if emission.Claim() {
		t.Error("a change of the previous account would still be written")
	}
	emission.Settle(nil)
}

// untilContacts reads past whatever else the session publishes, settling it, up to the
// next contact.updated, which it returns unsettled.
func untilContacts(t *testing.T, session *Session) *engine.Emission {
	t.Helper()
	for {
		emission := next(t, session)
		if emission.Type == protocol.EventContactUpdated {
			return emission
		}
		if emission.Settle != nil {
			emission.Settle(nil)
		}
	}
}

// renameOnThePhone files a name the way whatsmeow does before it dispatches the change,
// and dispatches it.
func renameOnThePhone(t *testing.T, session *Session, phone, name string) {
	t.Helper()
	saveContact(t, session, phone, "", name)
	jid := waTypes.NewJID(phone, waTypes.DefaultUserServer)
	if name == "" {
		session.handle(&waEvents.Contact{JID: jid})
		return
	}
	session.handle(&waEvents.Contact{JID: jid, Action: &waSyncAction.ContactAction{FullName: proto.String(name)}})
}

// The queue lives and dies with the session object. An instance that takes the account
// over starts with none of it, and the book the previous owner could not publish reaches
// the client from the new owner's first connection (#433).
func TestTheBookThePreviousOwnerCouldNotPublishComesFromTheNextOne(t *testing.T) {
	t.Parallel()

	first, container := newTestSession(t, "5511999990001")
	drain(t, first)
	if err := first.current().Store.Contacts.PutAllContactNames(t.Context(), []waStore.ContactEntry{
		{JID: waTypes.NewJID("5511999990101", waTypes.DefaultUserServer), FullName: "Ana da Silva"},
	}); err != nil {
		t.Fatalf("file the address book: %v", err)
	}
	first.handle(&waEvents.AppStateSyncComplete{Name: appstate.WAPatchCriticalUnblockLow})
	settledUpdates(t, first, errors.New("the stream is down"))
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
	contacts, _ := decode(t, emission.Payload)["contacts"].([]any)
	only, _ := contacts[0].(map[string]any)
	if len(contacts) != 1 || only["saved_name"] != "Ana da Silva" {
		t.Errorf("the new owner published %v, want the book the first one could not", contacts)
	}
	emission.Settle(nil)

	// Once per session, not once per connection: a reconnect is not a new owner.
	second.handle(&waEvents.Connected{})
	for {
		select {
		case extra := <-second.Events():
			if extra.Type == protocol.EventContactUpdated {
				t.Fatalf("a reconnect published the book again: %s", extra.Payload)
			}
			if extra.Settle != nil {
				extra.Settle(nil)
			}
			continue
		case <-time.After(100 * time.Millisecond):
		}
		break
	}
}

// A connection that comes up while an attempt is still waiting on the stream is what that
// attempt retries on when it fails, and the retry is dated when the change was learned,
// not when it finally went out.
func TestAConnectionDuringAFailingAttemptIsTheRetry(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	var clock atomic.Int64
	clock.Store(time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC).UnixMilli())
	session.wallClock = func() time.Time { return time.UnixMilli(clock.Load()) }
	drain(t, session)
	renameOnThePhone(t, session, "5511999990101", "Ana Compras")
	attempt := next(t, session)

	// An hour passes before the stream answers, and the retry goes out after it.
	clock.Add(time.Hour.Milliseconds())
	session.handle(&waEvents.Connected{})
	attempt.Settle(errors.New("the stream is down"))

	retry := untilContacts(t, session)
	contacts, _ := decode(t, retry.Payload)["contacts"].([]any)
	first, _ := contacts[0].(map[string]any)
	if first["saved_name"] != "Ana Compras" {
		t.Errorf("the retry published %v, want the change that failed", first)
	}
	if retry.At != attempt.At {
		t.Errorf("the retry is dated %d, want %d, when the change was learned", retry.At, attempt.At)
	}
	retry.Settle(nil)
}

// A book read while changes wait behind it already holds them, and they are not published
// after it: the client would see a contact go back to an older name before it settles. A
// name taken from somebody the book does not list is the exception, since the book cannot
// say it.
func TestTheBookDoesNotRollBackAChangeItAlreadyHolds(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	drain(t, session)
	saveContact(t, session, "5511999990102", "", "Bia")
	renameOnThePhone(t, session, "5511999990103", "Carla")
	held := next(t, session) // the worker waits here while the rest queues behind it

	session.handle(&waEvents.AppStateSyncComplete{Name: appstate.WAPatchCriticalUnblockLow})
	renameOnThePhone(t, session, "5511999990101", "Ana B")
	renameOnThePhone(t, session, "5511999990101", "Ana C")
	renameOnThePhone(t, session, "5511999990102", "")
	held.Settle(nil)

	book := contactUpdates(t, session)
	names := map[string]any{}
	for _, contact := range book {
		party, _ := contact["party"].(map[string]any)
		phone, _ := party["phone"].(string)
		names[phone] = contact["saved_name"]
	}
	if names["5511999990101"] != "Ana C" || names["5511999990103"] != "Carla" {
		t.Fatalf("the book published %v, want the names the store holds now", names)
	}
	if _, listed := names["5511999990102"]; listed {
		t.Fatalf("the book lists a contact whose name was taken away: %v", names)
	}
	cleared := contactUpdates(t, session)
	party, _ := cleared[0]["party"].(map[string]any)
	if saved, present := cleared[0]["saved_name"]; party["phone"] != "5511999990102" || !present || saved != nil {
		t.Errorf("after the book came %v, want the name taken from the contact it does not list", cleared)
	}
	quiet(t, session, "the renames the book already holds were published after it")
}

// A book a previous account left in the queue does not take the next account's changes
// with it: it is dropped as it reaches the head, and the change behind it goes out.
func TestABookFromThePreviousAccountDoesNotSwallowTheNextOnesChanges(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	drain(t, session)
	renameOnThePhone(t, session, "5511999990101", "Ana Compras")
	held := next(t, session)
	session.handle(&waEvents.AppStateSyncComplete{Name: appstate.WAPatchCriticalUnblockLow})
	held.Settle(nil)
	book := next(t, session)
	book.Settle(errors.New("the stream is down"))

	// The account changes, and the next one's phone renames somebody. The connection is
	// what tries again, whether or not the failed worker has stopped by then.
	session.aliases.forget()
	renameOnThePhone(t, session, "5511999990102", "Bia")
	session.handle(&waEvents.Connected{})
	emission := untilContacts(t, session)
	emission.Settle(nil)
	listed, _ := decode(t, emission.Payload)["contacts"].([]any)
	contacts := make([]map[string]any, 0, len(listed))
	for _, one := range listed {
		contact, _ := one.(map[string]any)
		contacts = append(contacts, contact)
	}
	party, _ := contacts[0]["party"].(map[string]any)
	if len(contacts) != 1 || party["phone"] != "5511999990102" || contacts[0]["saved_name"] != "Bia" {
		t.Errorf("the next account's change came out as %v", contacts)
	}
}

// A party named while the session holds a device that has not paired yet gets no saved
// name and does not bring the process down: whatsmeow installs the contact store only
// when the pairing saves the device, and a logout puts such a device under a history
// replay that is still naming people.
func TestAPartyNamedOnAnUnpairedDeviceHasNoSavedName(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "")
	named := session.party(t.Context(), waTypes.NewJID("5511999990101", waTypes.DefaultUserServer))
	if named.Phone != "5511999990101" || named.SavedName != "" {
		t.Errorf("the party is %+v, want the number and no saved name", named)
	}
}

// The account can change between a book's own check and its count of the queue, and a
// change of the next account that lands in that window is not in this book's store: the
// compaction leaves it where it is. Built by hand, since the window is between two lines.
func TestABookDoesNotCompactAwayAnotherAccountsChange(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	drain(t, session)
	current := session.aliases.learning()
	book := contactJob{generation: current, book: true}
	theNext := contactJob{generation: current + 1, update: contactUpdate{
		Party: protocol.Party{Phone: "5511999990102"}, SavedName: proto.String("Bia"),
	}}
	session.contacts.mu.Lock()
	session.contacts.jobs = []contactJob{book, theNext}
	session.contacts.mu.Unlock()

	if !session.publishContactJob(&book) {
		t.Fatal("an empty book was not published")
	}
	session.contacts.mu.Lock()
	jobs := slices.Clone(session.contacts.jobs)
	session.contacts.mu.Unlock()
	if len(jobs) != 2 || jobs[1].generation != current+1 {
		t.Errorf("the queue after the book is %+v, want the next account's change still in it", jobs)
	}
}

// slowBook holds the first book read open until released, so the worker is still in it
// after the session has gone quiet on the event stream.
type slowBook struct {
	waStore.ContactStore
	release <-chan struct{}
	done    *atomic.Bool
}

func (b slowBook) GetAllContacts(ctx context.Context) (map[waTypes.JID]waTypes.ContactInfo, error) {
	<-b.release
	defer b.done.Store(true)
	return b.ContactStore.GetAllContacts(ctx)
}

// drain is where a test hands the session back to itself before touching its fields, and
// the book read on the first connection runs off the dispatch. A drain that returned with
// that read still going let the test rewrite the store under it (#448).
func TestDrainWaitsForTheFirstBookRead(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	client := session.current()
	release := make(chan struct{})
	var done atomic.Bool
	client.Store.Contacts = slowBook{ContactStore: client.Store.Contacts, release: release, done: &done}

	// The read is held until drain has gone quiet on the stream with the worker still in
	// it, which is when a drain that only watched the stream returned. No clock decides it.
	session.handle(&waEvents.Connected{})
	var once sync.Once
	drainSeeingTheWorker(t, session, func() { once.Do(func() { close(release) }) })

	if !done.Load() {
		t.Fatal("drain returned while the first book read was still running")
	}
}
