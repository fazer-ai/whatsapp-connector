package whatsmeow

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/proto/waSyncAction"
	waStore "go.mau.fi/whatsmeow/store"
	waTypes "go.mau.fi/whatsmeow/types"
	waEvents "go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
)

// whileRead runs during calls before the book is read, the way changes arrive while the
// store is being read: after the queue was counted and before the read returns.
type whileRead struct {
	waStore.ContactStore
	during func()
	once   *sync.Once
}

func (w whileRead) GetAllContacts(ctx context.Context) (map[waTypes.JID]waTypes.ContactInfo, error) {
	w.once.Do(w.during)
	return w.ContactStore.GetAllContacts(ctx)
}

// Two renames that arrive while the book is being read are in what it reads, and still in
// the queue after it. The book shows the newest; the older of the two must not follow it
// and put the name back before the newer settles it again (#442).
func TestRenamesThatArriveWhileTheBookIsReadDoNotRollItBack(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	drain(t, session)
	saveContact(t, session, "5511999990101", "", "Ana A")
	client := session.current()
	client.Store.Contacts = whileRead{ContactStore: client.Store.Contacts, once: new(sync.Once), during: func() {
		renameOnThePhone(t, session, "5511999990101", "Ana B")
		renameOnThePhone(t, session, "5511999990101", "Ana C")
	}}

	session.handle(&waEvents.AppStateSyncComplete{Name: appstate.WAPatchCriticalUnblockLow})
	book := contactUpdates(t, session)
	if len(book) != 1 || book[0]["saved_name"] != "Ana C" {
		t.Fatalf("the book published %v, want Ana C, which the store held when it was read", book)
	}
	after := contactUpdates(t, session)
	if len(after) != 1 || after[0]["saved_name"] != "Ana C" {
		t.Fatalf("after the book came %v, want only the newest rename", after)
	}
	quiet(t, session, "an older rename was published after a newer one")
}

// A change the book absorbs was learned after the sync that queued the book, and the book
// goes out dated by it rather than by the sync.
func TestTheBookIsDatedByTheNewestChangeItAbsorbed(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	var clock atomic.Int64
	clock.Store(1_000)
	session.wallClock = func() time.Time { return time.UnixMilli(clock.Load()) }
	drain(t, session)
	renameOnThePhone(t, session, "5511999990103", "Carla")
	held := next(t, session) // the worker waits here while the rest queues behind it

	session.handle(&waEvents.AppStateSyncComplete{Name: appstate.WAPatchCriticalUnblockLow})
	clock.Store(2_000)
	renameOnThePhone(t, session, "5511999990101", "Ana B")
	held.Settle(nil)

	book := next(t, session)
	if book.At != 2_000 {
		t.Fatalf("the book is dated %d, want the rename it absorbed at 2000", book.At)
	}
	book.Settle(nil)
	quiet(t, session, "the rename the book absorbed was published on its own too")
}

// renameUnder is a change whatsmeow files under one address only, the way it does.
func renameUnder(t *testing.T, session *Session, jid waTypes.JID, name string) {
	t.Helper()
	if err := session.current().Store.Contacts.PutContactName(t.Context(), jid, "", name); err != nil {
		t.Fatalf("file the contact %s: %v", jid, err)
	}
	if name == "" {
		session.handle(&waEvents.Contact{JID: jid})
		return
	}
	session.handle(&waEvents.Contact{JID: jid, Action: &waSyncAction.ContactAction{FullName: proto.String(name)}})
}

// knownPair has the session shown that phone and lid are one person, by a message that
// carried both, which is the only way it takes a pairing as known.
func knownPair(t *testing.T, session *Session, phone, lid waTypes.JID) {
	t.Helper()
	first := textMessage("3EB0PAIR"+lid.User, "oi")
	first.Info.Chat, first.Info.Sender, first.Info.SenderAlt = lid, lid, phone
	publishedBy(t, session, first)
}

func savedUnder(t *testing.T, session *Session, jid waTypes.JID) string {
	t.Helper()
	contact, err := session.current().Store.Contacts.GetContact(t.Context(), jid)
	if err != nil {
		t.Fatalf("read the contact %s: %v", jid, err)
	}
	return savedNameOf(contact.FirstName, contact.FullName)
}

// A change that arrives under one of a person's addresses is filed under the other too, so
// nothing that reads the number first brings the old name back.
func TestAChangeUnderOneAddressReachesThePersonsOtherRow(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name   string
		viaLID bool
		to     string
	}{
		{name: "a rename under the LID", viaLID: true, to: "Novo"},
		{name: "a rename under the number", to: "Novo"},
		{name: "a clear under the LID", viaLID: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			session, _ := newTestSession(t, "5511999990001")
			phone := waTypes.NewJID("5511999990101", waTypes.DefaultUserServer)
			lid := waTypes.NewJID("902001", waTypes.HiddenUserServer)
			saveContact(t, session, "5511999990102", "", "Bia")
			if err := session.current().Store.Contacts.PutContactName(t.Context(), phone, "", "Velho"); err != nil {
				t.Fatalf("file the number: %v", err)
			}
			if err := session.current().Store.Contacts.PutContactName(t.Context(), lid, "", "Velho"); err != nil {
				t.Fatalf("file the LID: %v", err)
			}
			knownPair(t, session, phone, lid)
			drain(t, session)

			changed := phone
			if tc.viaLID {
				changed = lid
			}
			renameUnder(t, session, changed, tc.to)
			published := contactUpdates(t, session)
			if len(published) != 1 {
				t.Fatalf("the change published %v, want one contact", published)
			}
			if saved, _ := published[0]["saved_name"].(string); saved != tc.to {
				t.Fatalf("the change published %v, want saved_name %q", published[0], tc.to)
			}
			for _, row := range []waTypes.JID{phone, lid} {
				if got := savedUnder(t, session, row); got != tc.to {
					t.Fatalf("the row under %s holds %q, want %q", row, got, tc.to)
				}
			}

			event := textMessage("3EB0AFTER", "oi")
			event.Info.Chat, event.Info.Sender = phone, phone
			message, _ := decode(t, publishedBy(t, session, event).Payload)["message"].(map[string]any)
			from, _ := message["sender"].(map[string]any)
			if saved, _ := from["saved_name"].(string); saved != tc.to {
				t.Fatalf("the next message names the sender %v, want %q", from, tc.to)
			}

			session.handle(&waEvents.AppStateSyncComplete{Name: appstate.WAPatchCriticalUnblockLow})
			names := map[string]any{}
			for _, contact := range contactUpdates(t, session) {
				party, _ := contact["party"].(map[string]any)
				phone, _ := party["phone"].(string)
				names[phone] = contact["saved_name"]
			}
			saved, listed := names["5511999990101"]
			switch {
			case tc.to == "" && listed:
				t.Fatalf("the book brings back %v for a contact whose name was cleared", saved)
			case tc.to != "" && saved != tc.to:
				t.Fatalf("the book names the contact %v, want %q", saved, tc.to)
			case names["5511999990102"] != "Bia":
				t.Fatalf("the book lost the other contact: %v", names)
			}
		})
	}
}

// A person whose other address the session does not know still has the change filed and
// published under the one it arrived on.
func TestAChangeWithNoKnownTwinIsStillFiled(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	drain(t, session)
	renameOnThePhone(t, session, "5511999990101", "Novo")
	published := contactUpdates(t, session)
	if len(published) != 1 || published[0]["saved_name"] != "Novo" {
		t.Fatalf("the change published %v, want Novo", published)
	}
	if got := savedNameMidPairing(t, session, "5511999990101"); got != "Novo" {
		t.Fatalf("the party is named %q, want Novo", got)
	}
	quiet(t, session, "a single rename was published twice")
}
