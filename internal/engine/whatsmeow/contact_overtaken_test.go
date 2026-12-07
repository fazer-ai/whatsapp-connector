package whatsmeow

import (
	"fmt"
	"runtime"
	"testing"

	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/proto/waSyncAction"
	waTypes "go.mau.fi/whatsmeow/types"
	waEvents "go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
)

// heldBehindCarla queues a rename and holds its publish, so whatever is queued next waits
// for the test to let the worker go.
func heldBehindCarla(t *testing.T) (session *Session, release func()) {
	t.Helper()
	session, _ = newTestSession(t, "5511999990001")
	drain(t, session)
	renameOnThePhone(t, session, "5511999990103", "Carla")
	held := next(t, session)
	return session, func() { held.Settle(nil) }
}

func lidAndName(t *testing.T, session *Session) string {
	t.Helper()
	contacts := contactUpdates(t, session)
	if len(contacts) != 1 {
		t.Fatalf("published %d contacts, want one", len(contacts))
	}
	party, _ := contacts[0]["party"].(map[string]any)
	return fmt.Sprintf("%v/%v", party["lid"], contacts[0]["saved_name"])
}

// One patch hands a number from one holder to the next (#457). whatsmeow writes both
// changes before it reports the first, so the number's row already holds the second
// holder's name when the first holder's change goes out, and the number still points at
// the first holder until the second change is reported. Nothing says the first holder
// moved past their name: the change is the client's only word about them.
func TestAChangeOfANumbersPreviousHolderGoesOutBeforeTheNextOneIsReported(t *testing.T) {
	t.Parallel()

	session, release := heldBehindCarla(t)
	phone := waTypes.NewJID("5511999990101", waTypes.DefaultUserServer)
	saveContact(t, session, phone.User, "", "Ana")
	session.handle(&waEvents.Contact{JID: phone, Action: &waSyncAction.ContactAction{FullName: proto.String("Ana"), LidJID: proto.String("902001@lid")}})
	saveContact(t, session, phone.User, "", "Bia") // the rest of the patch, not reported yet
	release()

	if got := lidAndName(t, session); got != "902001/Ana" {
		t.Fatalf("published %s, want the first holder's change", got)
	}
	session.handle(&waEvents.Contact{JID: phone, Action: &waSyncAction.ContactAction{FullName: proto.String("Bia"), LidJID: proto.String("902002@lid")}})
	if got := lidAndName(t, session); got != "902002/Bia" {
		t.Fatalf("published %s, want the second holder's change", got)
	}
}

// Two changes of one person in one patch, both reported before the first goes out. The
// later one is behind it in the queue, so the earlier would only show the client a name
// the person no longer has before the later one puts it right.
func TestAChangeOfAPersonWithALaterChangeQueuedIsNotPublished(t *testing.T) {
	t.Parallel()

	session, release := heldBehindCarla(t)
	phone := waTypes.NewJID("5511999990101", waTypes.DefaultUserServer)
	saveContact(t, session, phone.User, "", "Ana C")
	session.handle(&waEvents.Contact{JID: phone, Action: &waSyncAction.ContactAction{FullName: proto.String("Ana B")}})
	session.handle(&waEvents.Contact{JID: phone, Action: &waSyncAction.ContactAction{FullName: proto.String("Ana C")}})
	release()

	if got := lidAndName(t, session); got != "<nil>/Ana C" {
		t.Fatalf("published %s first, want only the later change", got)
	}
	nothingElseQueued(t, session)
}

// A later change of somebody else does not stand for this one. The number changed hands,
// the second holder's change is behind the first holder's in the queue, and the first
// holder's change is still the only word about them.
func TestALaterChangeOfAnotherHolderDoesNotDropTheChange(t *testing.T) {
	t.Parallel()

	session, release := heldBehindCarla(t)
	phone := waTypes.NewJID("5511999990101", waTypes.DefaultUserServer)
	saveContact(t, session, phone.User, "", "Ana")
	session.handle(&waEvents.Contact{JID: phone, Action: &waSyncAction.ContactAction{FullName: proto.String("Ana"), LidJID: proto.String("902001@lid")}})
	saveContact(t, session, phone.User, "", "Bia")
	other := waTypes.NewJID("5511999990102", waTypes.DefaultUserServer)
	session.handle(&waEvents.Contact{JID: other, Action: &waSyncAction.ContactAction{FullName: proto.String("Davi"), LidJID: proto.String("902009@lid")}})
	release()

	if got := lidAndName(t, session); got != "902001/Ana" {
		t.Fatalf("published %s, want the first holder's change", got)
	}
}

// A book on the stream that showed the person under the name their row holds now has moved
// the client past an older change still in the queue, even with nothing queued behind it.
func TestAChangeTheLastBookMovedPastIsNotPublished(t *testing.T) {
	t.Parallel()

	session, release := heldBehindCarla(t)
	phone := waTypes.NewJID("5511999990101", waTypes.DefaultUserServer)
	saveContact(t, session, phone.User, "", "Ana C")
	session.handle(&waEvents.AppStateSyncComplete{Name: appstate.WAPatchCriticalUnblockLow})
	session.handle(&waEvents.Contact{JID: phone, Action: &waSyncAction.ContactAction{FullName: proto.String("Ana B")}})
	release()

	contactUpdates(t, session) // the book, with Ana C
	nothingElseQueued(t, session)
}

// nothingElseQueued queues a rename of somebody else and requires it to be the next thing
// published: whatever was queued before it has been dealt with, and nothing of it went out.
func nothingElseQueued(t *testing.T, session *Session) {
	t.Helper()
	renameOnThePhone(t, session, "5511999990104", "Marco")
	contacts := contactUpdates(t, session)
	party, _ := contacts[0]["party"].(map[string]any)
	if len(contacts) != 1 || party["phone"] != "5511999990104" {
		t.Fatalf("published %v before the barrier, want nothing of what was queued", contacts)
	}
}

// A book read after a patch wrote a number's next holder into its row, before the new
// holder was reported, shows that name under the previous holder. Once the number is
// known to be the next holder's, that entry does not stand for the previous holder's
// change: it is the only word about them.
func TestABookOfARowThatChangedHandsDoesNotDropThePreviousHoldersChange(t *testing.T) {
	t.Parallel()

	session, release := heldBehindCarla(t)
	phone := waTypes.NewJID("5511999990101", waTypes.DefaultUserServer)
	session.handle(&waEvents.AppStateSyncComplete{Name: appstate.WAPatchCriticalUnblockLow})
	session.handle(&waEvents.Contact{JID: phone, Action: &waSyncAction.ContactAction{FullName: proto.String("Ana"), LidJID: proto.String("902001@lid")}})
	saveContact(t, session, phone.User, "", "Bia") // the next holder, written and not reported
	release()
	book := next(t, session) // the number as 902001/Bia, held on the stream
	looking, done := session.looking()
	session.aliases.observe(looking, phone, waTypes.NewJID("902002", waTypes.HiddenUserServer)) // the new holder is reported
	done()
	book.Settle(nil)

	if got := lidAndName(t, session); got != "902001/Ana" {
		t.Fatalf("published %s, want the previous holder's change", got)
	}
}

// A book that showed the person under another name than their row holds now says nothing
// about this change: the row moved after the book read it.
func TestABookThatShowedAnotherNameDoesNotDropTheChange(t *testing.T) {
	t.Parallel()

	session, release := heldBehindCarla(t)
	phone := waTypes.NewJID("5511999990101", waTypes.DefaultUserServer)
	saveContact(t, session, phone.User, "", "Ana A")
	session.handle(&waEvents.AppStateSyncComplete{Name: appstate.WAPatchCriticalUnblockLow})
	release()
	book := next(t, session) // read with Ana A, and held on the stream
	saveContact(t, session, phone.User, "", "Ana C")
	session.handle(&waEvents.Contact{JID: phone, Action: &waSyncAction.ContactAction{FullName: proto.String("Ana B")}})
	book.Settle(nil)

	if got := lidAndName(t, session); got != "<nil>/Ana B" {
		t.Fatalf("published %s, want the change", got)
	}
}

// A book whose entry for the number is its next holder does not stand for the previous
// holder's change, whatever name the row holds.
func TestABookOfTheNextHolderDoesNotDropThePreviousHoldersChange(t *testing.T) {
	t.Parallel()

	session, release := heldBehindCarla(t)
	phone := waTypes.NewJID("5511999990101", waTypes.DefaultUserServer)
	session.handle(&waEvents.AppStateSyncComplete{Name: appstate.WAPatchCriticalUnblockLow})
	saveContact(t, session, phone.User, "", "Bia")
	session.handle(&waEvents.Contact{JID: phone, Action: &waSyncAction.ContactAction{FullName: proto.String("Ana"), LidJID: proto.String("902001@lid")}})
	looking, done := session.looking()
	session.aliases.observe(looking, phone, waTypes.NewJID("902002", waTypes.HiddenUserServer)) // the number changes hands
	done()
	release()

	contactUpdates(t, session) // the book, with the number as 902002/Bia
	if got := lidAndName(t, session); got != "902001/Ana" {
		t.Fatalf("published %s, want the previous holder's change", got)
	}
}

// The book is let go once the queue empties. A change that arrives on its own afterwards
// is not held against a book the client has long had: it is the only word there is.
func TestABookIsNotHeldAgainstAChangeThatArrivesOnceTheQueueIsEmpty(t *testing.T) {
	t.Parallel()

	session, release := heldBehindCarla(t)
	phone := waTypes.NewJID("5511999990101", waTypes.DefaultUserServer)
	saveContact(t, session, phone.User, "", "Ana C")
	session.handle(&waEvents.AppStateSyncComplete{Name: appstate.WAPatchCriticalUnblockLow})
	release()
	contactUpdates(t, session) // the book, with Ana C
	for {
		session.contacts.mu.Lock()
		running := session.contacts.running
		session.contacts.mu.Unlock()
		if !running {
			break
		}
		runtime.Gosched()
	}

	session.handle(&waEvents.Contact{JID: phone, Action: &waSyncAction.ContactAction{FullName: proto.String("Ana B")}})
	if got := lidAndName(t, session); got != "<nil>/Ana B" {
		t.Fatalf("published %s, want the change", got)
	}
}

// A book read for one account says nothing about a change of the next one, even when it
// showed the same address under the name the row holds now.
func TestABookOfThePreviousAccountDoesNotDropAChangeOfTheNext(t *testing.T) {
	t.Parallel()

	session, release := heldBehindCarla(t)
	phone := waTypes.NewJID("5511999990101", waTypes.DefaultUserServer)
	saveContact(t, session, phone.User, "", "Ana C")
	session.handle(&waEvents.AppStateSyncComplete{Name: appstate.WAPatchCriticalUnblockLow})
	release()
	book := next(t, session) // read for this account, with Ana C, and held on the stream
	session.aliases.forget() // the account changes
	session.handle(&waEvents.Contact{JID: phone, Action: &waSyncAction.ContactAction{FullName: proto.String("Ana B")}})
	book.Settle(nil)

	if got := lidAndName(t, session); got != "<nil>/Ana B" {
		t.Fatalf("published %s, want the next account's change", got)
	}
}
