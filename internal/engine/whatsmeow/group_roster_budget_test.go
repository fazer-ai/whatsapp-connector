package whatsmeow

import (
	"fmt"
	"testing"
	"time"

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

// A store that does not answer costs a roster one budget, not one per participant: the
// description of a group of a hundred comes back as soon as the description of a group of
// one does, with every participant and both of their addresses, and without the saved
// names it could not read (#441).
func TestARosterSpendsOneStoreBudgetWhateverItsSize(t *testing.T) {
	t.Parallel()

	const limit = 100 * time.Millisecond
	for _, size := range []int{1, 100} {
		container, session := stalledStore(t)
		session.storeLimit = limit
		hold(t, container)

		began := time.Now()
		described := session.describeGroup(session.aliases.stamp(t.Context()), rosterOf(size))
		took := time.Since(began)

		// The owner's lookup and the roster's: two budgets, whatever the size. A ceiling
		// of ten leaves room for a slow run and is still a tenth of what a hundred
		// participants cost when every one of them waits out its own.
		if took > 10*limit {
			t.Errorf("a roster of %d took %s on a store that does not answer, want at most %s", size, took, 10*limit)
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
