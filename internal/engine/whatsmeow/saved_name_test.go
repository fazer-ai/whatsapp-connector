package whatsmeow

import (
	"fmt"
	"testing"

	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/proto/waSyncAction"
	waStore "go.mau.fi/whatsmeow/store"
	waTypes "go.mau.fi/whatsmeow/types"
	waEvents "go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"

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

// contactUpdates reads one contact.updated and holds it to the contract.
func contactUpdates(t *testing.T, session *Session) []map[string]any {
	t.Helper()
	payload := published(t, session, protocol.EventContactUpdated, "event_contact_updated")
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
	for i := 1; i <= 37; i++ {
		phone := fmt.Sprintf("55119999902%02d", i)
		want[phone] = fmt.Sprintf("Agenda %02d", i)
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
	if frames >= 37 || biggest < 2 {
		t.Errorf("37 contacts went out in %d frames of at most %d, want a few batches", frames, biggest)
	}
	quiet(t, session, "the address book went out in its batches")
}

// A contact the phone emptied out without removing is as unnamed as one it removed.
func TestAContactLeftWithNoNameIsPublishedWithNoName(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	drain(t, session)
	saveContact(t, session, "5511999990101", "Ana", "Ana Compras")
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
