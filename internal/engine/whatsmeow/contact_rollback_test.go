package whatsmeow

import (
	"context"
	"errors"
	"fmt"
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
// the queue after it. The book shows the newest, which stands for both: the older must not
// follow it and put the name back, and the newer has nothing to add (#442).
func TestRenamesThatArriveWhileTheBookIsReadDoNotRollItBack(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	var clock atomic.Int64
	clock.Store(1_000)
	session.wallClock = func() time.Time { return time.UnixMilli(clock.Load()) }
	drain(t, session)
	saveContact(t, session, "5511999990101", "", "Ana A")
	client := session.current()
	client.Store.Contacts = whileRead{ContactStore: client.Store.Contacts, once: new(sync.Once), during: func() {
		clock.Store(2_000)
		renameOnThePhone(t, session, "5511999990101", "Ana B")
		clock.Store(3_000)
		renameOnThePhone(t, session, "5511999990101", "Ana C")
	}}

	session.handle(&waEvents.AppStateSyncComplete{Name: appstate.WAPatchCriticalUnblockLow})
	emission := next(t, session)
	book := decode(t, emission.Payload)["contacts"].([]any)
	if len(book) != 1 || book[0].(map[string]any)["saved_name"] != "Ana C" {
		t.Fatalf("the book published %v, want Ana C, which the store held when it was read", book)
	}
	if emission.At != 3_000 {
		t.Fatalf("the book is dated %d, want 3000, when the rename it shows was learned", emission.At)
	}
	emission.Settle(nil)
	quiet(t, session, "a rename the book shows was published after it")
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

// A book whose publish fails goes out on the next attempt dated as it would have the first
// time: the change it absorbed is out of the queue by then and cannot date it again.
func TestABookTriedAgainKeepsTheDateOfWhatItAbsorbed(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	var clock atomic.Int64
	clock.Store(1_000)
	session.wallClock = func() time.Time { return time.UnixMilli(clock.Load()) }
	drain(t, session)
	renameOnThePhone(t, session, "5511999990103", "Carla")
	held := next(t, session)

	session.handle(&waEvents.AppStateSyncComplete{Name: appstate.WAPatchCriticalUnblockLow})
	clock.Store(2_000)
	renameOnThePhone(t, session, "5511999990101", "Ana B")
	held.Settle(nil)
	next(t, session).Settle(errors.New("redis is gone"))

	session.contactsConnected()
	if again := next(t, session); again.At != 2_000 {
		t.Fatalf("the book tried again is dated %d, want 2000 as the first attempt was", again.At)
	}
}

// whatsmeow writes every change of a patch before it reports the first, so the store holds
// the patch's last word when each report comes in. Whatever the order, both rows end up
// with the newest change, and a change the store has already moved past writes nothing.
func TestChangesOfOnePatchLeaveBothRowsWithTheNewest(t *testing.T) {
	t.Parallel()

	phone := waTypes.NewJID("5511999990101", waTypes.DefaultUserServer)
	lid := waTypes.NewJID("902001", waTypes.HiddenUserServer)
	type change struct {
		under waTypes.JID
		name  string
	}
	for _, tc := range []struct {
		name  string
		patch []change
		want  string
		// lidWant is what the LID row ends with when it is not want: a row the patch
		// cleared names nobody, and the rename after it does not save the person there.
		lidWant *string
	}{
		{name: "the LID then the number", patch: []change{{lid, "Um"}, {phone, "Dois"}}, want: "Dois"},
		{name: "the number then the LID", patch: []change{{phone, "Um"}, {lid, "Dois"}}, want: "Dois"},
		{name: "the LID, the number, the LID", patch: []change{{lid, "Um"}, {phone, "Dois"}, {lid, "Tres"}}, want: "Tres"},
		{name: "twice under the number", patch: []change{{phone, "Um"}, {phone, "Dois"}}, want: "Dois"},
		{name: "a clear under the LID, then a rename under the number", patch: []change{{lid, ""}, {phone, "Dois"}}, want: "Dois", lidWant: proto.String("")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			session, _ := newTestSession(t, "5511999990001")
			for _, row := range []waTypes.JID{phone, lid} {
				if err := session.current().Store.Contacts.PutContactName(t.Context(), row, "", "Velho"); err != nil {
					t.Fatalf("file %s: %v", row, err)
				}
			}
			knownPair(t, session, phone, lid)
			drain(t, session)

			for _, c := range tc.patch {
				if err := session.current().Store.Contacts.PutContactName(t.Context(), c.under, "", c.name); err != nil {
					t.Fatalf("file %s: %v", c.under, err)
				}
			}
			for _, c := range tc.patch {
				action := &waSyncAction.ContactAction{}
				if c.name != "" {
					action.FullName = proto.String(c.name)
				}
				session.handle(&waEvents.Contact{JID: c.under, Action: action})
			}
			for _, row := range []waTypes.JID{phone, lid} {
				want := tc.want
				if row == lid && tc.lidWant != nil {
					want = *tc.lidWant
				}
				if got := savedUnder(t, session, row); got != want {
					t.Fatalf("the row under %s holds %q, want %q", row, got, want)
				}
			}
		})
	}
}

// A change reported after the store moved past it under its own address leaves the other
// row alone, instead of putting a name there that the change after it has to take back.
// That holds as well for a row this session wrote a name into before: a later change
// replaced that name, so the row is not holding it for this one.
func TestAStaleChangeWritesNothing(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		// before is a rename under the LID, filed under the number by this session,
		// ahead of the patch.
		before string
	}{
		{name: "a row only whatsmeow wrote"},
		{name: "a row this session wrote into before", before: "Um"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			session, _ := newTestSession(t, "5511999990001")
			phone := waTypes.NewJID("5511999990101", waTypes.DefaultUserServer)
			lid := waTypes.NewJID("902001", waTypes.HiddenUserServer)
			for _, row := range []waTypes.JID{phone, lid} {
				if err := session.current().Store.Contacts.PutContactName(t.Context(), row, "", "Velho"); err != nil {
					t.Fatalf("file %s: %v", row, err)
				}
			}
			knownPair(t, session, phone, lid)
			drain(t, session)
			want := "Velho"
			if tc.before != "" {
				renameUnder(t, session, lid, tc.before)
				contactUpdates(t, session)
				want = tc.before
			}

			if err := session.current().Store.Contacts.PutContactName(t.Context(), phone, "", "Tres"); err != nil {
				t.Fatalf("file the number: %v", err)
			}
			session.handle(&waEvents.Contact{JID: phone, Action: &waSyncAction.ContactAction{FullName: proto.String("Dois")}})
			if got := savedUnder(t, session, lid); got != want {
				t.Fatalf("a change the store had moved past wrote %q under the LID, want %q left", got, want)
			}
		})
	}
}

// The store keeps a row for everybody the account has met, under their push name. A change
// under the person's other address does not give that row a saved name: it would be a
// second contact in the book, under an address the phone never saved.
func TestAChangeDoesNotSaveTheOtherAddressWhenThePhoneNeverDid(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name     string
		pushOnly bool
	}{
		{name: "a row with only a push name", pushOnly: true},
		{name: "no row at all"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			session, _ := newTestSession(t, "5511999990001")
			phone := waTypes.NewJID("5511999990101", waTypes.DefaultUserServer)
			lid := waTypes.NewJID("902001", waTypes.HiddenUserServer)
			if tc.pushOnly {
				if _, _, err := session.current().Store.Contacts.PutPushName(t.Context(), phone, "Ana do Zap"); err != nil {
					t.Fatalf("file the push name: %v", err)
				}
			}
			if err := session.current().Store.Contacts.PutContactName(t.Context(), lid, "", "Velho"); err != nil {
				t.Fatalf("file the LID: %v", err)
			}
			knownPair(t, session, phone, lid)
			drain(t, session)

			renameUnder(t, session, lid, "Novo")
			contactUpdates(t, session)
			if got := savedUnder(t, session, phone); got != "" {
				t.Fatalf("the number was given the saved name %q", got)
			}
			session.handle(&waEvents.AppStateSyncComplete{Name: appstate.WAPatchCriticalUnblockLow})
			if book := contactUpdates(t, session); len(book) != 1 || book[0]["saved_name"] != "Novo" {
				t.Fatalf("the book is %v, want the one contact the phone saved", book)
			}
		})
	}
}

// failingPut refuses writes under one address, the way a store can time out on the write
// that files a change under the person's other row.
type failingPut struct {
	waStore.ContactStore
	under waTypes.JID
}

func (f failingPut) PutContactName(ctx context.Context, jid waTypes.JID, first, full string) error {
	if jid == f.under {
		return errors.New("the store timed out")
	}
	return f.ContactStore.PutContactName(ctx, jid, first, full)
}

// A change the book shows with another name is not in it: the book read the person's other
// row, which the write that should have filed the change there did not reach. A clear is
// the plainest case, since a book lists only who has a name, and the change is the
// client's only word about it either way, so it follows the book.
func TestAChangeTheBookContradictsIsStillPublished(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		to   string
	}{
		{name: "a clear"},
		{name: "a rename", to: "Novo"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			session, _ := newTestSession(t, "5511999990001")
			phone := waTypes.NewJID("5511999990101", waTypes.DefaultUserServer)
			lid := waTypes.NewJID("902001", waTypes.HiddenUserServer)
			for _, row := range []waTypes.JID{phone, lid} {
				if err := session.current().Store.Contacts.PutContactName(t.Context(), row, "", "Velho"); err != nil {
					t.Fatalf("file %s: %v", row, err)
				}
			}
			knownPair(t, session, phone, lid)
			drain(t, session)
			renameOnThePhone(t, session, "5511999990103", "Carla")
			held := next(t, session)

			session.handle(&waEvents.AppStateSyncComplete{Name: appstate.WAPatchCriticalUnblockLow})
			client := session.current()
			client.Store.Contacts = failingPut{ContactStore: client.Store.Contacts, under: phone}
			renameUnder(t, session, lid, tc.to)
			held.Settle(nil)

			var last any = "nothing"
			for _, contact := range contactUpdates(t, session) { // the book
				if party, _ := contact["party"].(map[string]any); party["phone"] == phone.User {
					last = contact["saved_name"]
				}
			}
			if after := contactUpdates(t, session); len(after) == 1 {
				last = after[0]["saved_name"]
			}
			var want any
			if tc.to != "" {
				want = tc.to
			}
			if last != want {
				t.Fatalf("the client is left with %v for the contact, want %v", last, want)
			}
		})
	}
}

// A book read for one account does not stand for a change of the next one, even when the
// account changes while the book is being read and the change names the same person the
// same way: the book is not published, so the change is the only word that goes out.
func TestABookDoesNotAbsorbAChangeOfTheNextAccount(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	drain(t, session)
	renameOnThePhone(t, session, "5511999990103", "Carla")
	held := next(t, session)

	client := session.current()
	client.Store.Contacts = whileRead{ContactStore: client.Store.Contacts, once: new(sync.Once), during: func() {
		session.aliases.forget()
		renameOnThePhone(t, session, "5511999990101", "Ana")
	}}
	session.handle(&waEvents.AppStateSyncComplete{Name: appstate.WAPatchCriticalUnblockLow})
	held.Settle(nil)

	for {
		emission := next(t, session)
		if emission.Claim != nil && !emission.Claim() {
			emission.Settle(nil) // the book, which the account change has orphaned
			continue
		}
		contacts, _ := decode(t, emission.Payload)["contacts"].([]any)
		if len(contacts) != 1 || contacts[0].(map[string]any)["saved_name"] != "Ana" {
			t.Fatalf("published %v, want the change of the account the session has now", contacts)
		}
		emission.Settle(nil)
		return
	}
}

// A change reported after the store already holds a later one of the same address -- the
// rest of its patch -- is not published on its own: the later one follows it, and
// publishing the earlier first would roll the name back after a book already showed the
// later one.
func TestAChangeTheStoreMovedPastIsNotPublished(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	drain(t, session)
	saveContact(t, session, "5511999990101", "", "Ana A")
	renameOnThePhone(t, session, "5511999990103", "Carla")
	held := next(t, session)

	jid := waTypes.NewJID("5511999990101", waTypes.DefaultUserServer)
	client := session.current()
	client.Store.Contacts = whileRead{ContactStore: client.Store.Contacts, once: new(sync.Once), during: func() {
		// B and C of one patch, both written, and only B reported before the book is read.
		saveContact(t, session, jid.User, "", "Ana C")
		session.handle(&waEvents.Contact{JID: jid, Action: &waSyncAction.ContactAction{FullName: proto.String("Ana B")}})
	}}
	session.handle(&waEvents.AppStateSyncComplete{Name: appstate.WAPatchCriticalUnblockLow})
	held.Settle(nil)

	var names []any
	for _, contact := range contactUpdates(t, session) {
		if party, _ := contact["party"].(map[string]any); party["phone"] == jid.User {
			names = append(names, contact["saved_name"])
		}
	}
	session.handle(&waEvents.Contact{JID: jid, Action: &waSyncAction.ContactAction{FullName: proto.String("Ana C")}})
	for _, contact := range contactUpdates(t, session) {
		names = append(names, contact["saved_name"])
	}
	if len(names) != 2 || names[0] != "Ana C" || names[1] != "Ana C" {
		t.Fatalf("the client saw %v, want the book's Ana C and the change that brought it", names)
	}
	quiet(t, session, "the change the store had moved past was published")
}

// A book that shows a person's last change stands for every earlier change of that person
// queued with it. A clear under the LID that a rename under the number follows leaves the
// LID's row empty for good, so the store check never catches the clear: published after the
// book, it would take away the name the book just gave.
func TestABookTakesInTheEarlierChangesOfAPersonItShows(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	phone := waTypes.NewJID("5511999990101", waTypes.DefaultUserServer)
	lid := waTypes.NewJID("902001", waTypes.HiddenUserServer)
	for _, row := range []waTypes.JID{phone, lid} {
		if err := session.current().Store.Contacts.PutContactName(t.Context(), row, "", "Velho"); err != nil {
			t.Fatalf("file %s: %v", row, err)
		}
	}
	knownPair(t, session, phone, lid)
	drain(t, session)
	renameOnThePhone(t, session, "5511999990103", "Carla")
	held := next(t, session)

	session.handle(&waEvents.AppStateSyncComplete{Name: appstate.WAPatchCriticalUnblockLow})
	for _, write := range []struct {
		under waTypes.JID
		name  string
	}{{lid, ""}, {phone, "Dois"}} { // one patch: both written, then both reported
		if err := session.current().Store.Contacts.PutContactName(t.Context(), write.under, "", write.name); err != nil {
			t.Fatalf("file %s: %v", write.under, err)
		}
	}
	session.handle(&waEvents.Contact{JID: lid})
	session.handle(&waEvents.Contact{JID: phone, Action: &waSyncAction.ContactAction{FullName: proto.String("Dois")}})
	held.Settle(nil)

	var names []any
	for _, contact := range contactUpdates(t, session) {
		if party, _ := contact["party"].(map[string]any); party["phone"] == phone.User {
			names = append(names, contact["saved_name"])
		}
	}
	renameOnThePhone(t, session, "5511999990104", "Marco") // a barrier: what was queued is out
	for _, contact := range contactUpdates(t, session) {
		if party, _ := contact["party"].(map[string]any); party["phone"] == phone.User {
			names = append(names, contact["saved_name"])
		}
	}
	if len(names) != 1 || names[0] != "Dois" {
		t.Fatalf("the client saw %v for the contact, want only the book's Dois", names)
	}
}

// A number handed to somebody else is two people under one address. The first holder's
// change is not overtaken by the second holder's name in the number's row: it is the
// client's only word about the first of them.
func TestAChangeOfANumbersPreviousHolderIsStillPublished(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	drain(t, session)
	renameOnThePhone(t, session, "5511999990103", "Carla")
	held := next(t, session)

	phone := waTypes.NewJID("5511999990101", waTypes.DefaultUserServer)
	saveContact(t, session, phone.User, "", "Ana")
	session.handle(&waEvents.Contact{JID: phone, Action: &waSyncAction.ContactAction{FullName: proto.String("Ana"), LidJID: proto.String("902001@lid")}})
	saveContact(t, session, phone.User, "", "Bia")
	session.handle(&waEvents.Contact{JID: phone, Action: &waSyncAction.ContactAction{FullName: proto.String("Bia"), LidJID: proto.String("902002@lid")}})
	held.Settle(nil)

	var got []string
	for range 2 {
		contacts := contactUpdates(t, session)
		party, _ := contacts[0]["party"].(map[string]any)
		got = append(got, fmt.Sprintf("%v/%v", party["lid"], contacts[0]["saved_name"]))
	}
	if got[0] != "902001/Ana" || got[1] != "902002/Bia" {
		t.Fatalf("published %v, want each holder's change", got)
	}
}

// The book shows a number with the name its holder has now. A queued change of the
// number's previous holder that happens to carry the same name is about somebody else, and
// the book, which names the holder by their LID, does not stand for it.
func TestABookDoesNotTakeInAChangeOfANumbersPreviousHolder(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	drain(t, session)
	renameOnThePhone(t, session, "5511999990103", "Carla")
	held := next(t, session)

	phone := waTypes.NewJID("5511999990101", waTypes.DefaultUserServer)
	session.handle(&waEvents.AppStateSyncComplete{Name: appstate.WAPatchCriticalUnblockLow})
	saveContact(t, session, phone.User, "", "Ana")
	session.handle(&waEvents.Contact{JID: phone, Action: &waSyncAction.ContactAction{FullName: proto.String("Ana"), LidJID: proto.String("902001@lid")}})
	looking, done := session.looking()
	session.aliases.observe(looking, phone, waTypes.NewJID("902002", waTypes.HiddenUserServer)) // the number changes hands
	done()
	held.Settle(nil)

	var lids []any
	for range 2 {
		for _, contact := range contactUpdates(t, session) {
			if party, _ := contact["party"].(map[string]any); party["phone"] == phone.User {
				lids = append(lids, party["lid"])
			}
		}
	}
	if len(lids) != 2 || lids[0] != "902002" || lids[1] != "902001" {
		t.Fatalf("the number went out for %v, want the book's holder and then the previous one's change", lids)
	}
}
