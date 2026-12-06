package whatsmeow

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	waStore "go.mau.fi/whatsmeow/store"
	waTypes "go.mau.fi/whatsmeow/types"
)

// rosterOf is a group of n participants, each named by number and LID the way WhatsApp
// sends a roster.
func rosterOf(n int) *waTypes.GroupInfo {
	info := &waTypes.GroupInfo{JID: waTypes.NewJID("120363000000000001", waTypes.GroupServer)}
	for i := range n {
		info.Participants = append(info.Participants, waTypes.GroupParticipant{
			JID:         waTypes.NewJID(fmt.Sprintf("%d", 900000+i), waTypes.HiddenUserServer),
			PhoneNumber: waTypes.NewJID(fmt.Sprintf("55119%07d", i), waTypes.DefaultUserServer),
			LID:         waTypes.NewJID(fmt.Sprintf("%d", 900000+i), waTypes.HiddenUserServer),
		})
	}
	return info
}

// recordingContacts stands in for the session's contact store and writes down every read
// it is asked for: the address, and the deadline the read was given. It knows nobody, and
// answers at once, or, stalled, not until that deadline.
type recordingContacts struct {
	waStore.ContactStore
	stalled bool

	mu        sync.Mutex
	asked     []waTypes.JID
	deadlines []time.Time
}

func (r *recordingContacts) GetContact(ctx context.Context, jid waTypes.JID) (waTypes.ContactInfo, error) {
	deadline, _ := ctx.Deadline()
	r.mu.Lock()
	r.asked = append(r.asked, jid)
	r.deadlines = append(r.deadlines, deadline)
	r.mu.Unlock()
	if r.stalled {
		<-ctx.Done()
		return waTypes.ContactInfo{}, ctx.Err()
	}
	return waTypes.ContactInfo{}, nil
}

// ownedRosterOf is rosterOf with an owner who is not one of the participants.
func ownedRosterOf(n int) *waTypes.GroupInfo {
	info := rosterOf(n)
	info.OwnerJID = waTypes.NewJID("899999", waTypes.HiddenUserServer)
	info.OwnerPN = waTypes.NewJID("5511988888888", waTypes.DefaultUserServer)
	return info
}

func recordContacts(t *testing.T, session *Session, stalled bool) *recordingContacts {
	t.Helper()
	recording := &recordingContacts{ContactStore: session.current().Store.Contacts, stalled: stalled}
	session.current().Store.Contacts = recording
	return recording
}

// Every saved name of a group, the owner's and each participant's, is read against one
// deadline whatever the size of the group: a bound that started again for each of them
// would let a store that does not answer hold the account for the bound times the roster
// (#441).
func TestAGroupReadsItsSavedNamesAgainstOneDeadline(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	recording := recordContacts(t, session, false)

	const size = 20
	session.describeGroup(session.aliases.stamp(t.Context()), ownedRosterOf(size))
	asked := map[string]bool{}
	for _, jid := range recording.asked {
		asked[jid.User] = true
	}
	for i := range size {
		if phone := fmt.Sprintf("55119%07d", i); !asked[phone] {
			t.Errorf("participant %d (%s) was not asked for a saved name", i, phone)
		}
	}
	if !asked["5511988888888"] {
		t.Error("the owner was not asked for a saved name")
	}
	first := recording.deadlines[0]
	if first.IsZero() {
		t.Fatal("the group read the store with no deadline")
	}
	for i, deadline := range recording.deadlines {
		if !deadline.Equal(first) {
			t.Fatalf("read %d had the deadline %s, want the group's one %s", i, deadline, first)
		}
	}
}

// A store that does not answer spends the group's budget on the owner, and no participant
// is asked after: they come back with both of the addresses the group gave, and without the
// saved names it could not read.
func TestAGroupStopsAskingOnceItsBudgetIsSpent(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	session.storeLimit = 20 * time.Millisecond
	recording := recordContacts(t, session, true)

	const size = 50
	info := ownedRosterOf(size)
	described := session.describeGroup(session.aliases.stamp(t.Context()), info)
	for _, jid := range recording.asked {
		if jid.User != info.OwnerPN.User && jid.User != info.OwnerJID.User {
			t.Errorf("the store was asked about %s after the group's budget was spent", jid)
		}
	}
	if len(described.Participants) != size {
		t.Fatalf("a roster of %d came back with %d participants", size, len(described.Participants))
	}
	for i, member := range described.Participants {
		if member.Party.Phone != fmt.Sprintf("55119%07d", i) || member.Party.LID != fmt.Sprintf("%d", 900000+i) {
			t.Errorf("participant %d came back as %+v, want both of the addresses the group gave", i, member.Party)
		}
		if member.Party.SavedName != "" {
			t.Errorf("participant %d has a saved name read from a store that does not answer", i)
		}
	}
}

// A store that answers still names everybody it has a name for.
func TestARosterOnAStoreThatAnswersCarriesTheSavedNames(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	saveContact(t, session, "551190000000", "", "Ana Ribeiro")
	saveContact(t, session, "551190000001", "", "Bruno Costa")
	info := rosterOf(2)
	info.Participants[0].PhoneNumber = waTypes.NewJID("551190000000", waTypes.DefaultUserServer)
	info.Participants[1].PhoneNumber = waTypes.NewJID("551190000001", waTypes.DefaultUserServer)

	described := session.describeGroup(session.aliases.stamp(t.Context()), info)
	if len(described.Participants) != 2 {
		t.Fatalf("the roster came back with %d participants", len(described.Participants))
	}
	for i, want := range []string{"Ana Ribeiro", "Bruno Costa"} {
		if got := described.Participants[i].Party.SavedName; got != want {
			t.Errorf("participant %d is named %q, want %q", i, got, want)
		}
	}
}
