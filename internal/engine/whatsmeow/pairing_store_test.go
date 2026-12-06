package whatsmeow

import (
	"testing"

	wm "go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waAdv"
	waTypes "go.mau.fi/whatsmeow/types"
	waEvents "go.mau.fi/whatsmeow/types/events"

	"github.com/fazer-ai/whatsapp-connector/internal/protocol"
)

const pairingPhone = "5511999990001"

func pairingJID(t *testing.T) waTypes.JID {
	t.Helper()
	jid, err := waTypes.ParseJID(pairingPhone + ":12@" + waTypes.DefaultUserServer)
	if err != nil {
		t.Fatalf("ParseJID: %v", err)
	}
	return jid
}

// midPairing is a session whose device is where whatsmeow's handlePair leaves it between
// setting the device's ID and the save that installs its stores (#444): an ID, and a
// contact store that is the fence around nothing.
func midPairing(t *testing.T) *Session {
	t.Helper()
	session, _ := newTestSession(t, "")
	jid := pairingJID(t)
	session.current().Store.ID = &jid
	return session
}

// savedDevice finishes what handlePair does next: the account, and the save that installs
// the stores the fence is then put back over.
func savedDevice(t *testing.T, session *Session) {
	t.Helper()
	device := session.current().Store
	device.Account = &waAdv.ADVSignedDeviceIdentity{
		Details: make([]byte, 32), AccountSignature: make([]byte, 64),
		AccountSignatureKey: make([]byte, 32), DeviceSignature: make([]byte, 64),
	}
	if err := device.Save(t.Context()); err != nil {
		t.Fatalf("Save: %v", err)
	}
}

func savedNameMidPairing(t *testing.T, session *Session, phone string) string {
	t.Helper()
	return session.party(t.Context(), waTypes.NewJID(phone, waTypes.DefaultUserServer)).SavedName
}

// A party named while the pairing is between the two writes is named without the address
// book, instead of reaching a store that is not there and taking the process down.
func TestAPartyNamedWhileTheDeviceIsPairingHasNoSavedNameAndNoPanic(t *testing.T) {
	t.Parallel()

	session := midPairing(t)
	if got := savedNameMidPairing(t, session, "5511999990101"); got != "" {
		t.Fatalf("a party named mid-pairing carries saved_name %q", got)
	}
	named := &protocol.Party{Phone: "5511999990101"}
	session.nameFromStore(t.Context(), named)
	if named.SavedName != "" || named.PushName != "" {
		t.Fatalf("a party resolved mid-pairing carries names: %+v", named)
	}
}

// Nor is the address book read, or queued to be, by a connection that comes up then.
func TestNoAddressBookIsReadWhileTheDeviceIsPairing(t *testing.T) {
	t.Parallel()

	session := midPairing(t)
	book, settled := session.readAddressBook()
	if len(book) != 0 || !settled {
		t.Fatalf("read %d contacts (settled=%v) from a device with no stores", len(book), settled)
	}
	session.contactsConnected()
	session.contacts.mu.Lock()
	opened, queued := session.contacts.opened, len(session.contacts.jobs)
	session.contacts.mu.Unlock()
	if opened || queued != 0 {
		t.Fatalf("a connection mid-pairing queued the book (opened=%v, jobs=%d)", opened, queued)
	}
}

// The save alone is not the signal: the session takes the store as readable from the
// pairing's success, which whatsmeow dispatches after the save, and then the names are
// there.
func TestAPairingThatSucceededOpensTheAddressBook(t *testing.T) {
	t.Parallel()

	session := midPairing(t)
	savedDevice(t, session)
	saveContact(t, session, "5511999990101", "Ana", "Ana Agenda")
	if got := savedNameMidPairing(t, session, "5511999990101"); got != "" {
		t.Fatalf("a party named before the pairing reported success carries saved_name %q", got)
	}

	session.handle(&waEvents.PairSuccess{ID: pairingJID(t), Platform: "android"})
	if emission := next(t, session); emission.Type != protocol.EventPairingSuccess {
		t.Fatalf("the session published %s, want the pairing's success", emission.Type)
	}
	if got := savedNameMidPairing(t, session, "5511999990101"); got != "Ana Agenda" {
		t.Fatalf("after the pairing the saved name is %q, want the address book's", got)
	}
	book, settled := session.readAddressBook()
	if !settled || len(book) != 1 {
		t.Fatalf("after the pairing the book read %d contacts (settled=%v), want the one saved", len(book), settled)
	}
}

// A pairing that failed leaves the device as unreadable as it found it.
func TestAPairingThatFailedLeavesTheAddressBookClosed(t *testing.T) {
	t.Parallel()

	session := midPairing(t)
	session.handle(&waEvents.PairError{ID: pairingJID(t), Error: wm.ErrPairInvalidDeviceIdentityHMAC})
	if _, readable := session.contactStore(); readable {
		t.Fatal("a failed pairing opened the contact store")
	}
	if got := savedNameMidPairing(t, session, "5511999990101"); got != "" {
		t.Fatalf("a party named after a failed pairing carries saved_name %q", got)
	}
}

// A session that resumes a device already paired reads names from the start, and a client
// built on a new device after a logout does not, until its own pairing succeeds.
func TestTheAddressBookIsReadableExactlyWhileTheClientHasAPairedDevice(t *testing.T) {
	t.Parallel()

	session, container := newTestSession(t, pairingPhone)
	saveContact(t, session, "5511999990101", "Ana", "Ana Agenda")
	if got := savedNameMidPairing(t, session, "5511999990101"); got != "Ana Agenda" {
		t.Fatalf("a resumed session names the party %q, want the address book's", got)
	}

	fresh, err := container.For("other-" + t.Name()).Device(t.Context())
	if err != nil {
		t.Fatalf("Device: %v", err)
	}
	if !session.adopt(t.Context(), wm.NewClient(fresh, nil)) {
		t.Fatal("the session would not take the new client")
	}
	jid := pairingJID(t)
	session.current().Store.ID = &jid
	if _, readable := session.contactStore(); readable {
		t.Fatal("a client on a device with no stores is taken as readable")
	}
	if got := savedNameMidPairing(t, session, "5511999990101"); got != "" {
		t.Fatalf("a party named on the new client carries saved_name %q", got)
	}
}
