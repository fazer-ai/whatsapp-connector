package whatsmeow

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"
	"time"

	waStore "go.mau.fi/whatsmeow/store"
	waTypes "go.mau.fi/whatsmeow/types"
	waEvents "go.mau.fi/whatsmeow/types/events"

	"github.com/fazer-ai/whatsapp-connector/internal/engine"
	"github.com/fazer-ai/whatsapp-connector/internal/protocol"
)

// slowContacts is the session's contact store on a test clock: every read of a saved name
// moves the clock on by step before it answers, the way a cold read on a busy store spends
// the budget it was given.
type slowContacts struct {
	waStore.ContactStore
	clock *atomic.Int64 // milliseconds
	step  time.Duration
	// meanwhile runs during every read, for what else happens while it waits.
	meanwhile func()
}

func (c *slowContacts) GetContact(ctx context.Context, jid waTypes.JID) (waTypes.ContactInfo, error) {
	c.clock.Add(c.step.Milliseconds())
	if meanwhile := c.meanwhile; meanwhile != nil {
		c.meanwhile = nil
		meanwhile()
	}
	return c.ContactStore.GetContact(ctx, jid)
}

// onATestClock is a presence session whose clocks both read clock, with the contact store
// slowed by step a read, and the forwarder parked so what is posted stays on the board.
func onATestClock(t *testing.T, step time.Duration) (*Session, *atomic.Int64) {
	t.Helper()
	session := newPresenceSession(t, "5511999990001")
	saveContact(t, session, "5511999990002", "", "Ana Ribeiro")
	clock := &atomic.Int64{}
	clock.Store(1_000_000)
	session.wallClock = func() time.Time { return time.UnixMilli(clock.Load()) }
	session.elapsed = func() time.Duration { return time.Duration(clock.Load()) * time.Millisecond }
	session.picked = make(chan struct{}, 1)
	blockTheForwarder(t, session)
	session.current().Store.Contacts = &slowContacts{ContactStore: session.current().Store.Contacts, clock: clock, step: step}
	return session, clock
}

func onlyOnBoard(t *testing.T, session *Session) engine.Emission {
	t.Helper()
	waiting := onBoard(session)
	if len(waiting) != 1 {
		t.Fatalf("%d presences are waiting, want one", len(waiting))
	}
	return waiting[0]
}

func payloadOf(t *testing.T, emission *engine.Emission) map[string]any {
	t.Helper()
	var payload map[string]any
	if err := json.Unmarshal(emission.Payload, &payload); err != nil {
		t.Fatalf("decode %s: %v", emission.Type, err)
	}
	return payload
}

var anaTyping = waTypes.MessageSource{
	Chat:   waTypes.NewJID("5511999990002", waTypes.DefaultUserServer),
	Sender: waTypes.NewJID("5511999990002", waTypes.DefaultUserServer),
}

// A typing indicator is dated when it arrived and lives from then, however long naming
// the person who types took: a slow saved-name lookup neither makes it look newer nor
// gives it longer to be shown (#443). It still carries the name.
func TestATypingIndicatorIsDatedWhenItArrived(t *testing.T) {
	t.Parallel()

	const slow = 3 * time.Second
	session, clock := onATestClock(t, slow)
	arrived := clock.Load()
	session.chatPresence(&waEvents.ChatPresence{MessageSource: anaTyping, State: waTypes.ChatPresenceComposing})

	typing := onlyOnBoard(t, session)
	if typing.At != arrived {
		t.Errorf("the typing is dated %d, want %d, when it arrived", typing.At, arrived)
	}
	spent := time.Duration(clock.Load()-arrived) * time.Millisecond
	if spent == 0 {
		t.Fatal("naming the sender did not read the store, so this measured nothing")
	}
	if typing.Expires == nil {
		t.Fatal("a typing indicator was posted with no sense of when it stops being true")
	}
	if left := typing.Expires(); left != presenceLife-spent {
		t.Errorf("the typing has %s left, want %s: its life less the %s the lookup took", left, presenceLife-spent, spent)
	}
	sender, _ := payloadOf(t, &typing)["sender"].(map[string]any)
	if sender["saved_name"] != "Ana Ribeiro" {
		t.Errorf("the typing names its sender %v, want the saved name", sender)
	}
}

// One whose lookup outlasted its whole life is over before it is posted: it does not
// reach the board, and a stop still waiting there for the same chat keeps its place, so
// the client is still told the typing ended.
func TestATypingIndicatorThatWentStaleDuringTheLookupLeavesTheStop(t *testing.T) {
	t.Parallel()

	session, _ := onATestClock(t, 0)
	session.chatPresence(&waEvents.ChatPresence{MessageSource: anaTyping, State: waTypes.ChatPresencePaused})
	slow := session.current().Store.Contacts.(*slowContacts)
	slow.step = presenceLife + time.Second
	session.chatPresence(&waEvents.ChatPresence{MessageSource: anaTyping, State: waTypes.ChatPresenceComposing})

	waiting := onlyOnBoard(t, session)
	if state := stateOf(t, &waiting); state != string(protocol.TypingPaused) {
		t.Errorf("the board holds %q, want the stop that was waiting", state)
	}
}

// Somebody coming online is dated when it arrived too, and a fact does not perish however
// long the lookup took. It carries the name.
func TestAnAvailabilityIsDatedWhenItArrived(t *testing.T) {
	t.Parallel()

	session, clock := onATestClock(t, presenceLife+time.Second)
	arrived := clock.Load()
	session.presence(&waEvents.Presence{From: waTypes.NewJID("5511999990002", waTypes.DefaultUserServer)})

	online := onlyOnBoard(t, session)
	if online.At != arrived {
		t.Errorf("the availability is dated %d, want %d, when it arrived", online.At, arrived)
	}
	if clock.Load() == arrived {
		t.Fatal("naming the party did not read the store, so this measured nothing")
	}
	if online.Expires != nil {
		t.Error("an availability was given a life, and a fact has none")
	}
	party, _ := payloadOf(t, &online)["party"].(map[string]any)
	if party["saved_name"] != "Ana Ribeiro" {
		t.Errorf("the availability names %v, want the saved name", party)
	}
}

// A typing indicator belongs to the socket that reported it. When that socket is replaced
// while the sender is being named, and the new one reports the same chat in the meantime,
// the old state does not take the new one's place: the client gets the new socket's.
func TestAStateFromAReplacedSocketDoesNotDisplaceTheNewOnes(t *testing.T) {
	t.Parallel()

	session, _ := onATestClock(t, time.Second)
	session.current().Store.Contacts.(*slowContacts).meanwhile = func() {
		session.setConnected(false)
		session.setConnected(true)
		session.chatPresence(&waEvents.ChatPresence{MessageSource: anaTyping, State: waTypes.ChatPresencePaused})
	}
	session.chatPresence(&waEvents.ChatPresence{MessageSource: anaTyping, State: waTypes.ChatPresenceComposing})

	current, _ := session.connection()
	session.boardMu.Lock()
	defer session.boardMu.Unlock()
	if len(session.board) != 1 {
		t.Fatalf("%d presences are on the board, want the new socket's", len(session.board))
	}
	for key := range session.board {
		if posted := session.board[key].transitions; posted != current {
			t.Errorf("the board holds a state from connection %d, want %d, the one that replaced it", posted, current)
		}
		emission := session.board[key].emission
		if state := stateOf(t, &emission); state != string(protocol.TypingPaused) {
			t.Errorf("the board holds %q, want the new socket's paused", state)
		}
	}
}
