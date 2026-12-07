package whatsmeow

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.mau.fi/whatsmeow/appstate"
	waStore "go.mau.fi/whatsmeow/store"
	waTypes "go.mau.fi/whatsmeow/types"
	waEvents "go.mau.fi/whatsmeow/types/events"

	"github.com/fazer-ai/whatsapp-connector/internal/engine"
	"github.com/fazer-ai/whatsapp-connector/internal/protocol"
	"github.com/fazer-ai/whatsapp-connector/internal/store"
)

// addressBookBatch is how many contacts one `contact.updated` carries when the whole
// address book arrives at once. A full sync of a business phone is thousands of contacts,
// and a frame per contact is thousands of stream entries for one moment; a single frame
// for all of them is one entry of unbounded size. A few hundred keeps a frame in the tens
// of kilobytes.
const addressBookBatch = 256

// contactUpdate is one entry of `contact.updated`: who, and the name the paired phone's
// address book has for them now. A nil name is a contact the book no longer has, and it
// is published as an explicit null so a client drops the name it was showing.
type contactUpdate struct {
	Party     protocol.Party `json:"party"`
	SavedName *string        `json:"saved_name"`
}

type contactUpdated struct {
	Contacts []contactUpdate `json:"contacts"`
}

// savedNameOf is the name the phone shows for a contact: the full name, or the first name
// when that is all the contact was saved with.
func savedNameOf(first, full string) string {
	if full != "" {
		return full
	}
	return first
}

// contactStore is the contact store of the client this session is on, and whether there is
// one to read. Asked of the session rather than of the device: see storeReadable.
func (s *Session) contactStore() (waStore.ContactStore, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.storeReadable || s.client == nil || s.client.Store == nil || s.client.Store.Contacts == nil {
		return nil, false
	}
	return s.client.Store.Contacts, true
}

// savedNameFromStore fills in the name the address book has for a party, asking both of
// its addresses. A store that will not answer leaves the party without it: the name is an
// annotation, and nothing that names a party fails for want of one.
//
// Bounded here rather than by the caller, because some callers hand in a context with no
// deadline at all: a group creation renders the group it made with the command's own, and
// a store stalled at that moment would hold the account's executor for good.
func (s *Session) savedNameFromStore(ctx context.Context, named *protocol.Party) {
	// A logout rebuilds the client under a party being named, so a device with no stores
	// is reachable here, and the answer is no name.
	contacts, readable := s.contactStore()
	if !readable {
		return
	}
	ctx, done := context.WithTimeout(ctx, s.storeLimit)
	defer done()
	for _, address := range []protocol.Address{
		{Kind: protocol.AddressPhone, ID: named.Phone},
		{Kind: protocol.AddressLID, ID: named.LID},
	} {
		if address.ID == "" {
			continue
		}
		jid, err := jidOf(address)
		if err != nil {
			continue
		}
		// whatsmeow keeps every contact it has read in memory, a miss included, so this
		// is a store round trip the first time a party is named and not after.
		contact, err := contacts.GetContact(ctx, jid)
		if err != nil {
			s.log.Debug().Err(err).Str("kind", string(address.Kind)).
				Msg("could not read the saved name for a party")
			continue
		}
		if name := savedNameOf(contact.FirstName, contact.FullName); name != "" {
			named.SavedName = name
			return
		}
	}
}

// contactJob is one entry in the session's queue of `contact.updated`: either one change
// the phone made, or the whole book, read from the store when its turn comes. Both carry
// the account they belong to and when the session learned of them, which is what the
// emission is dated with however late or however many times it goes out.
type contactJob struct {
	generation uint64
	learned    int64
	book       bool
	update     contactUpdate
	// under is the address a change arrived on, whose row whatsmeow wrote it to.
	under waTypes.JID
	// reportedLID is a change whose report carried the LID itself. The party's LID can
	// also come from what the session had paired with the number, which may be the
	// number's previous holder.
	reportedLID bool
	// account is the account the job is for, whose record its publish goes on (#440).
	account string
	// snapshot is whether, when this book was asked for, the device's contact table held
	// the phone's snapshot: only such a book says who is gone (#440). Read when the job is
	// made, because whatsmeow stores the snapshot's version before it writes the contacts,
	// and a book read in between would take an empty table for the phone's. A read that
	// failed leaves it unknown, and the worker asks again when the book's turn comes.
	snapshot snapshotState
}

type snapshotState uint8

const (
	snapshotUnknown snapshotState = iota
	snapshotAbsent
	snapshotHeld
)

// contactQueue holds the contact changes not yet on the stream, in the order WhatsApp
// reported them.
//
// One worker publishes them, off whatsmeow's dispatch and one at a time, waiting for each
// to be settled before the next: two in flight at once could land in either order, and a
// rename overtaken by the clear before it leaves the client showing the name the phone
// just removed. A job that could not be published stays at the head of the queue for the
// next connection to try again, because nothing at WhatsApp sends a contact change twice
// and a full sync is announced once.
//
// The queue lives in memory, so it goes with the session: a new owner, or this one after a
// restart, starts from nothing. What brings the book back there is the first connection of
// every session, which queues the whole book from the store whatever the previous owner
// managed to publish. A client takes the names again the way it took them the first time.
type contactQueue struct {
	mu      sync.Mutex
	jobs    []contactJob
	running bool
	// again is a connection that came up while an attempt was still running, and is what
	// that attempt retries on if it fails: otherwise the failure would wait for the
	// connection after this one.
	again bool
	// opened is whether this session has queued the book of its first connection.
	opened bool
	// shown is what the books on the stream said, by address, and shownGeneration the
	// account they were read for (see onStream). A change queued with them that a book
	// already moved past is one `overtaken` drops. Let go once the queue empties, so an
	// idle session does not keep a copy of the book.
	shown           map[string]*contactUpdate
	shownGeneration uint64
}

// contactChanged queues one contact the phone saved, renamed or emptied (#433).
//
// whatsmeow suppresses these during a full sync, so one marked as coming from one is
// left to the book the sync's completion publishes: published here as well, it would go
// out twice.
func (s *Session) contactChanged(event *waEvents.Contact) {
	if event.FromFullSync {
		return
	}
	jids := []waTypes.JID{event.JID}
	reportedLID := event.JID.Server == waTypes.HiddenUserServer
	if lid, err := waTypes.ParseJID(event.Action.GetLidJID()); err == nil && !lid.IsEmpty() {
		jids = append(jids, lid)
		reportedLID = true
	}
	looking, done := s.looking()
	defer done()
	// The addresses only: the action is the news, and the store is only as current as
	// whatsmeow's write of it, so a name read from there could be the one this replaces.
	named := s.addresses(looking, jids...)
	if named.Phone == "" && named.LID == "" {
		return
	}
	named.SavedName = savedNameOf(event.Action.GetFirstName(), event.Action.GetFullName())
	// Taken before the store is touched below, so the change is dated when it was learned
	// and not after a write that can take as long as the store does.
	job := &contactJob{generation: s.aliases.learning(), learned: s.learned(), update: updateOf(&named), under: event.JID, account: s.pairedAccount(), reportedLID: reportedLID}
	s.fileOnBothRows(event, &named, job.generation)
	s.queueContacts(job)
}

// rowName is the name a contact row holds, the two halves WhatsApp keeps.
type rowName struct{ first, full string }

// filedRows are the contact rows this session wrote a name into on a change that arrived
// under the person's other address, with the name it wrote, for one account.
type filedRows struct {
	mu         sync.Mutex
	generation uint64
	names      map[waTypes.JID]rowName
}

// fileOnBothRows makes the person's two rows say what this change says. whatsmeow files a
// change only under the address it arrived on, and a person is often in the store under
// both their number and their LID: the row left behind keeps the old name, and since every
// reader asks the number first, the next message, a resolve or a book would bring that name
// back after the change was published (#442). A clear is written the same way, as no name.
//
// whatsmeow writes every change of a patch before it reports the first one, so when this
// runs the store already holds the last word of the patch, and a change can be stale here:
//
//   - The change's own row holding another name means a later change of the same address
//     came in the same patch, unless that name is one this function put there for the
//     other address. A stale change writes nothing, and the later one, reported after it,
//     does the writing.
//   - Otherwise this is the newest change the store has for its address, and it is written
//     to both rows. When it overwrites a later change of the other address from the same
//     patch, that change is reported after this one and finds its own row holding the name
//     written here, which is how it knows to write itself back. Reports come in the order
//     of the changes, so the last change of the patch is the last to write.
//
// Only a row that already names somebody is written: the store keeps a row for everybody
// the account has met, under their push name, and naming that one would add a second
// contact to the book, under an address the phone never saved.
//
// Best effort: a read or a write that fails leaves the rows as they were, and the change
// itself is already in the store and on its way out.
func (s *Session) fileOnBothRows(event *waEvents.Contact, named *protocol.Party, generation uint64) {
	address, ok := addressOf(event.JID)
	if !ok {
		return
	}
	var twin waTypes.JID
	switch {
	case address.Kind == protocol.AddressLID && named.Phone != "":
		twin = waTypes.NewJID(named.Phone, waTypes.DefaultUserServer)
	case address.Kind == protocol.AddressPhone && named.LID != "":
		twin = waTypes.NewJID(named.LID, waTypes.HiddenUserServer)
	default:
		return
	}
	contacts, readable := s.contactStore()
	if !readable {
		return
	}
	ctx, done := context.WithTimeout(s.ctx, s.storeLimit)
	defer done()
	said := rowName{first: event.Action.GetFirstName(), full: event.Action.GetFullName()}

	s.filed.mu.Lock()
	defer s.filed.mu.Unlock()
	if s.filed.generation != generation || s.filed.names == nil {
		s.filed.generation, s.filed.names = generation, make(map[waTypes.JID]rowName)
	}
	own, err := contacts.GetContact(ctx, event.JID)
	if err != nil {
		s.log.Warn().Err(err).Msg("could not read the row a contact change was filed under")
		return
	}
	held := rowName{first: own.FirstName, full: own.FullName}
	if held != said {
		written, wrote := s.filed.names[event.JID]
		if !wrote || held != written {
			return
		}
		if !s.fileRow(ctx, contacts, event.JID, said) {
			return
		}
	}
	other, err := contacts.GetContact(ctx, twin)
	if err != nil {
		s.log.Warn().Err(err).Msg("could not read the person's other contact row")
		return
	}
	if savedNameOf(other.FirstName, other.FullName) == "" || (rowName{first: other.FirstName, full: other.FullName}) == said {
		return
	}
	s.fileRow(ctx, contacts, twin, said)
}

// fileRow writes a name into a contact row and remembers it as written here.
func (s *Session) fileRow(ctx context.Context, contacts waStore.ContactStore, jid waTypes.JID, name rowName) bool {
	if err := contacts.PutContactName(ctx, jid, name.first, name.full); err != nil {
		s.log.Warn().Err(err).Msg("could not file a contact change under the person's other address")
		return false
	}
	s.filed.names[jid] = name
	return true
}

// addressBookSynced queues the whole address book after a full sync of the patch that
// carries it. whatsmeow writes the snapshot to the store without an event per contact, so
// the store is the only place to read it from, and it is complete by the time the sync is
// reported done.
func (s *Session) addressBookSynced(event *waEvents.AppStateSyncComplete) {
	if event.Name != appstate.WAPatchCriticalUnblockLow {
		return
	}
	// The contacts of the snapshot are written by now: whatsmeow sends this after it has
	// applied every patch the sync fetched.
	s.queueContacts(&contactJob{generation: s.aliases.learning(), learned: s.learned(), book: true, account: s.pairedAccount(),
		snapshot: s.snapshotNow()})
}

// contactsConnected is the queue's part in a connection coming up: the book on the first
// one this session has, and another go at whatever the last attempt left behind.
func (s *Session) contactsConnected() {
	// A device that has not paired yet has no store behind it to read a book from, and
	// whatsmeow installs one when the pairing saves it. The first connection that counts
	// is the first one with an account.
	_, paired := s.contactStore()
	s.contacts.mu.Lock()
	first := !s.contacts.opened && paired
	s.contacts.opened = s.contacts.opened || paired
	s.contacts.mu.Unlock()
	// Read outside the queue's lock, which the dispatch takes to queue every change, and
	// dated before it, when the book was asked for.
	var job contactJob
	if first {
		job = contactJob{generation: s.aliases.learning(), learned: s.learned(), book: true, account: s.pairedAccount()}
		job.snapshot = s.snapshotNow()
	}
	s.contacts.mu.Lock()
	if first {
		s.contacts.jobs = append(s.contacts.jobs, job)
	}
	if s.contacts.running {
		s.contacts.again = true
	}
	s.contacts.mu.Unlock()
	s.publishQueuedContacts()
}

func (s *Session) queueContacts(job *contactJob) {
	s.contacts.mu.Lock()
	s.contacts.jobs = append(s.contacts.jobs, *job)
	s.contacts.mu.Unlock()
	s.publishQueuedContacts()
}

// publishQueuedContacts starts the worker unless it is already running. Called when a job
// is queued and when a connection comes up, which is the retry for whatever the last
// attempt left behind.
func (s *Session) publishQueuedContacts() {
	s.contacts.mu.Lock()
	defer s.contacts.mu.Unlock()
	if s.contacts.running || len(s.contacts.jobs) == 0 {
		return
	}
	s.contacts.running = true
	go s.contactWorker()
}

func (s *Session) contactWorker() {
	for {
		s.contacts.mu.Lock()
		if len(s.contacts.jobs) == 0 {
			s.contacts.running = false
			s.contacts.shown = nil
			s.contacts.mu.Unlock()
			return
		}
		job := s.contacts.jobs[0]
		s.contacts.mu.Unlock()

		// A job from an account the session no longer has is not skipped here but at the
		// write, by the claim: the account can change while the job waits in the inbox,
		// which is after anything this loop could check.
		if !s.publishContactJob(&job) {
			// Left at the head, behind nothing, for the next connection. A book that got
			// partway is sent whole again: the client takes a name twice the same way it
			// takes it once.
			s.contacts.mu.Lock()
			if s.contacts.again {
				s.contacts.again = false
				s.contacts.mu.Unlock()
				continue
			}
			s.contacts.running = false
			s.contacts.mu.Unlock()
			return
		}
		s.contacts.mu.Lock()
		// Cleared, and the whole slice let go once it is empty: a burst that backed up
		// behind a slow publish would otherwise stay reachable from an idle session.
		s.contacts.jobs[0] = contactJob{}
		s.contacts.jobs = s.contacts.jobs[1:]
		if len(s.contacts.jobs) == 0 {
			s.contacts.jobs = nil
		}
		s.contacts.mu.Unlock()
	}
}

// publishContactJob publishes one job and reports whether all of it reached the stream.
func (s *Session) publishContactJob(job *contactJob) bool {
	// refused is a publish the claim turned away, which the session settles as done without
	// sending: nothing reached the client, so nothing goes off the record for it.
	var refused atomic.Bool
	claim := func() bool {
		ours := s.aliases.learning() == job.generation
		if !ours {
			refused.Store(true)
		}
		return ours
	}
	if job.generation != s.aliases.learning() {
		// A job left over from an account the session no longer has, dropped before it
		// does anything: a book would read the next account's store, and its compaction
		// below would take that account's changes out of the queue for a publish the
		// claim then refuses.
		return true
	}
	if !job.book {
		if s.overtaken(job) {
			return true
		}
		reading, done := context.WithTimeout(s.ctx, s.storeLimit)
		rows, err := s.store.NamedUnder(reading, job.account, job.update.Party.Phone, job.update.Party.LID)
		done()
		if err != nil {
			s.log.Warn().Err(err).Msg("could not read whether a contact is on record")
			return false
		}
		drop, add := newNamedRecord(rows).apply([]contactUpdate{job.update})
		if !s.putNamed(job.account, nil, add) {
			return false
		}
		if !s.publishSettled(protocol.EventContactUpdated, contactUpdated{Contacts: []contactUpdate{job.update}}, job.learned, claim) {
			return false
		}
		return refused.Load() || s.putNamed(job.account, drop, nil)
	}
	snapshot := job.snapshot
	if snapshot == snapshotUnknown {
		// Asked when the book was queued and not answered: the clears wait for an answer,
		// and the book for the next connection when there is none now. Asked before the
		// book is read, so a snapshot that lands in between is not taken for one the
		// table read before it already held.
		if snapshot = s.snapshotNow(); snapshot == snapshotUnknown {
			return false
		}
	}
	book, ok := s.readAddressBook()
	if !ok {
		return false
	}
	record, gone, departed, ok := s.goneFromBook(job.account, book, snapshot == snapshotHeld)
	if !ok {
		return false
	}
	shows := make(map[string]*contactUpdate, 2*len(book))
	for i := range book {
		for _, key := range partyKeys(&book[i].Party) {
			shows[key] = &book[i]
		}
	}
	// By address, before the queue is locked: a book that clears thousands, with as many
	// clears queued behind it, would otherwise compare each with each while the handler
	// waits to queue the next change (#465).
	clears := make(map[string][]*protocol.Party, 2*len(departed))
	for i := range departed {
		for _, key := range partyKeys(&departed[i]) {
			clears[key] = append(clears[key], &departed[i])
		}
	}
	// A change queued behind the book that the book shows, with the name the change gave,
	// is in it: published after it, it would say again what the book said. It goes, and so
	// does every change of the same person queued before it, each of which would put back
	// a name the book has moved past. The book is dated by the newest change it took in,
	// since those were learned after the sync that queued it and going out under the book's
	// own time would date the name earlier than the session knew it. Any other change stays
	// to be published after the book, because the book cannot stand for it: a name taken
	// away is never in a book, and a book that shows another name than the person's last
	// change read a row that change did not reach.
	learned := job.learned
	s.contacts.mu.Lock()
	jobs := s.contacts.jobs
	absorbed := make([]bool, len(jobs))
	byKey := make(map[string][]*protocol.Party)
	for i := len(jobs) - 1; i >= 1; i-- {
		change := &jobs[i]
		// Only this account's: a change of the next one is not in this book's store.
		if change.book || change.generation != job.generation {
			continue
		}
		party := &change.update.Party
		settledLater := slices.ContainsFunc(partyKeys(party), func(key string) bool {
			return slices.ContainsFunc(byKey[key], func(later *protocol.Party) bool { return samePerson(party, later) })
		})
		// A clear of somebody the book already clears is in it the way a name is.
		clearedToo := change.update.SavedName == nil && slices.ContainsFunc(partyKeys(party), func(key string) bool {
			return slices.ContainsFunc(clears[key], func(gone *protocol.Party) bool { return samePerson(party, gone) })
		})
		if !settledLater && !clearedToo && !inBook(&change.update, shows) {
			continue
		}
		absorbed[i] = true
		learned = max(learned, change.learned)
		if !settledLater {
			for _, key := range partyKeys(party) {
				byKey[key] = append(byKey[key], party)
			}
		}
	}
	kept := jobs[:1:1]
	for i := 1; i < len(jobs); i++ {
		if !absorbed[i] {
			kept = append(kept, jobs[i])
		}
	}
	// Kept on the book as well, so a publish that fails and is tried again on the next
	// connection goes out under the same date: the changes it absorbed are gone from the
	// queue by then.
	kept[0].learned = learned
	s.contacts.jobs = kept
	s.contacts.mu.Unlock()
	// The names gone go out last, in the book's own batches: a client that applies the
	// batches in order has every name the book gives before it clears any.
	entries := slices.Concat(book, gone)
	for start := 0; start < len(entries); start += addressBookBatch {
		batch := entries[start:min(start+addressBookBatch, len(entries))]
		drop, add := record.apply(batch)
		if !s.putNamed(job.account, nil, add) {
			return false
		}
		if !s.publishSettled(protocol.EventContactUpdated, contactUpdated{Contacts: batch}, learned, claim) {
			return false
		}
		s.onStream(job.generation, batch)
		if !refused.Load() && !s.putNamed(job.account, drop, nil) {
			return false
		}
	}
	// The rows the clears were for come off as they are, whether or not the record could
	// match a clear to them: two rows of one LID with two numbers disagree, and a clear by
	// the LID alone takes neither off by matching.
	if len(departed) > 0 && !refused.Load() {
		rows := make([]store.NamedContact, len(departed))
		for i := range departed {
			rows[i] = store.NamedContact{Phone: departed[i].Phone, LID: departed[i].LID}
		}
		if !s.putNamed(job.account, rows, nil) {
			return false
		}
	}
	return true
}

// goneFromBook is a `null` entry for every person on the account's record that the book no
// longer has (#440), beside the record it read and the parties those entries clear. A full
// sync writes the contact table from the phone's snapshot, so a contact emptied on the phone
// while no session was connected comes back with no name and no event, and the record of
// what the client was shown is the only thing that still knows it is showing one.
//
// A person is in the book when an entry of it is the same person: one that shares an
// address and does not disagree on the other. A number now held by somebody else is not
// them, and their entry names them by the addresses nobody in the book holds, so the clear
// cannot be read as one for the new holder.
//
// Only a book read from a store that has taken the phone's snapshot says who is not in the
// book: a device paired anew, after a repair for one, starts with an empty contact table,
// and a book read from it before the sync lands would clear every name the client has. The
// record is not readable without a store answering, and a book published without it would
// leave those names standing, so a failed read keeps the book for the next connection.
func (s *Session) goneFromBook(account string, book []contactUpdate, synced bool) (record *namedRecord, gone []contactUpdate, departed []protocol.Party, ok bool) {
	if _, readable := s.contactStore(); !readable || account == "" {
		return newNamedRecord(nil), nil, nil, true
	}
	reading, done := context.WithTimeout(s.ctx, s.storeLimit)
	defer done()
	rows, err := s.store.Named(reading, account)
	if err != nil {
		s.log.Warn().Err(err).Msg("could not read which contacts the client was shown with a name")
		return nil, nil, nil, false
	}
	record = newNamedRecord(rows)
	if !synced {
		return record, nil, nil, true
	}
	shows := newNamedRecord(nil)
	for i := range book {
		shows.put(store.NamedContact{Phone: book[i].Party.Phone, LID: book[i].Party.LID})
	}
	// Who is in the book is settled first, row by row, because a person on record twice by
	// one LID with two numbers can be named under the number they have now and nothing
	// else: the row of their old number then finds no entry, and a clear of the LID would
	// take away the name the same batch gives.
	var leaving []protocol.Party
	named := make(map[string]bool)
	for _, person := range rows {
		party := partyOf(person)
		// In the book when an entry is them, or is somebody on record as them under another
		// row: a publish that stopped between its add and its drop leaves a person on two
		// rows, one by the LID alone and one by both addresses.
		if slices.ContainsFunc(record.samePeople(&party), func(row store.NamedContact) bool {
			candidate := partyOf(row)
			// The entry cannot contradict them either, not only the row in between: a row
			// by the number alone matches the number's next holder as well.
			return slices.ContainsFunc(shows.samePeople(&candidate), func(entry store.NamedContact) bool {
				named := partyOf(entry)
				return !disagree(&party, &named)
			})
		}) {
			if party.LID != "" {
				named[party.LID] = true
			}
			continue
		}
		leaving = append(leaving, party)
	}
	said := make(map[protocol.Party]bool)
	for _, party := range leaving {
		if party.LID != "" && named[party.LID] {
			// Still named under another row of theirs. The row stays on record for the
			// book that no longer names them under either.
			continue
		}
		// Named by the LID when there is one, because a LID is never handed to somebody
		// else and a number is: a clear that also carried the number would tell the client
		// it is theirs, when it may belong to a new holder this account has not shown it.
		// Only an address nobody in the book holds goes out. A row with a number and no
		// LID never gets here while an entry holds that number: the two do not disagree,
		// so the entry is them and the check above kept the row.
		var unambiguous protocol.Party
		switch {
		case party.LID != "" && len(shows.byKey["lid:"+party.LID]) == 0:
			unambiguous.LID = party.LID
		case party.LID == "":
			unambiguous.Phone = party.Phone
		}
		if unambiguous.Phone == "" && unambiguous.LID == "" {
			// The address is somebody else's in this book, and an entry has to name
			// somebody. It stays on record for a book that can name them.
			continue
		}
		departed = append(departed, party)
		// One person can be on record twice by one LID with two numbers, rows that never
		// merge: one clear says it for both.
		if !said[unambiguous] {
			said[unambiguous] = true
			gone = append(gone, contactUpdate{Party: unambiguous})
		}
	}
	return record, gone, departed, true
}

// snapshotNow reports whether this device holds the phone's snapshot of the address book:
// a device paired anew, after a repair for one, starts with an empty contact table, and a
// book read from it before the snapshot lands says nothing about who is gone. A device
// with no store behind it holds none. A version that cannot be read is unknown.
func (s *Session) snapshotNow() snapshotState {
	appState, readable := s.appStateStore()
	if !readable {
		return snapshotAbsent
	}
	reading, done := context.WithTimeout(s.ctx, s.storeLimit)
	defer done()
	version, _, err := appState.GetAppStateVersion(reading, string(appstate.WAPatchCriticalUnblockLow))
	if err != nil {
		s.log.Warn().Err(err).Msg("could not read whether the address book has been synced")
		return snapshotUnknown
	}
	if version > 0 {
		return snapshotHeld
	}
	return snapshotAbsent
}

// appStateStore is contactStore for the app state: a logout rebuilds the client with an
// unpaired device whose stores are wrapped around nothing.
func (s *Session) appStateStore() (waStore.AppStateStore, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.storeReadable || s.client == nil || s.client.Store == nil || s.client.Store.AppState == nil {
		return nil, false
	}
	return s.client.Store.AppState, true
}

// pairedAccount is the account the session is paired with, by its number, or "" before a
// pairing: the same key the store binds the session under.
func (s *Session) pairedAccount() string {
	phone, _ := s.identity()
	return phone
}

func partyOf(person store.NamedContact) protocol.Party {
	return protocol.Party{Phone: person.Phone, LID: person.LID}
}

// putNamed writes a change to the account's record, and reports whether the job can go on.
//
// The names go on before the publish that shows them and the clears come off after the one
// that says them, so a process that stops in between leaves the record saying more than the
// client saw and never less: a later book that clears a name the client never had costs
// nothing, and one that cannot clear a name the client has is the defect this record exists
// for. A failed write keeps the job for the next connection. A record that is not this
// account's any more has nothing to catch up with: the publish is for that account's client.
func (s *Session) putNamed(account string, drop, add []store.NamedContact) bool {
	if account == "" || (len(drop) == 0 && len(add) == 0) {
		return true
	}
	writing, done := context.WithTimeout(s.ctx, s.storeLimit)
	defer done()
	err := s.store.PutNamed(writing, account, drop, add)
	if err == nil || errors.Is(err, store.ErrNotThisAccount) {
		return true
	}
	s.log.Warn().Err(err).Msg("could not record what the client was shown, keeping the change to try again")
	return false
}

// namedRecord is an account's record in memory, indexed by address so a book of thousands
// is matched against it without comparing every pair.
type namedRecord struct {
	rows  map[store.NamedContact]bool
	byKey map[string][]store.NamedContact
}

func newNamedRecord(rows []store.NamedContact) *namedRecord {
	record := &namedRecord{rows: make(map[store.NamedContact]bool, len(rows)), byKey: make(map[string][]store.NamedContact, 2*len(rows))}
	for _, row := range rows {
		record.put(row)
	}
	return record
}

func (r *namedRecord) put(row store.NamedContact) {
	if r.rows[row] {
		return
	}
	r.rows[row] = true
	party := partyOf(row)
	for _, key := range partyKeys(&party) {
		r.byKey[key] = append(r.byKey[key], row)
	}
}

func (r *namedRecord) remove(row store.NamedContact) {
	if !r.rows[row] {
		return
	}
	delete(r.rows, row)
	party := partyOf(row)
	for _, key := range partyKeys(&party) {
		r.byKey[key] = slices.DeleteFunc(r.byKey[key], func(kept store.NamedContact) bool { return kept == row })
	}
}

// samePeople are the rows that may be this party: they share an address and do not
// disagree on the other.
func (r *namedRecord) samePeople(party *protocol.Party) []store.NamedContact {
	var found []store.NamedContact
	for _, key := range partyKeys(party) {
		for _, row := range r.byKey[key] {
			candidate := partyOf(row)
			if samePerson(party, &candidate) && !slices.Contains(found, row) {
				found = append(found, row)
			}
		}
	}
	return found
}

// apply puts these entries on the record, in order, and returns what a write has to drop
// and add for it: a name puts the person on, under every address the entry and the record
// know them by together, and a `null` takes them off. A row of somebody else who shares an
// address stays. An entry that two rows could both be, rows that disagree with each other,
// changes nothing: it names a number that changed hands by that number alone, and the
// record keeps both people until an entry says which one it is. Rows that only differ by
// an address one of them lacks are one person, and merge.
func (r *namedRecord) apply(entries []contactUpdate) (drop, add []store.NamedContact) {
	was := make(map[store.NamedContact]bool)
	touch := func(row store.NamedContact) {
		if _, seen := was[row]; !seen {
			was[row] = r.rows[row]
		}
	}
	for i := range entries {
		entry := &entries[i]
		party := entry.Party
		matches := r.samePeople(&party)
		if !compatible(matches) {
			continue
		}
		merged := store.NamedContact{Phone: party.Phone, LID: party.LID}
		for _, row := range matches {
			if merged.Phone == "" {
				merged.Phone = row.Phone
			}
			if merged.LID == "" {
				merged.LID = row.LID
			}
			touch(row)
			r.remove(row)
		}
		if entry.SavedName != nil {
			touch(merged)
			r.put(merged)
		}
	}
	for row, before := range was {
		switch now := r.rows[row]; {
		case before && !now:
			drop = append(drop, row)
		case !before && now:
			add = append(add, row)
		}
	}
	sortNamed(drop)
	sortNamed(add)
	return drop, add
}

// compatible reports whether these rows can all be one person: no two of them name a
// different number, or a different LID. A row by the number alone and one by the number
// and the LID are one person whose LID was learned in between.
func compatible(rows []store.NamedContact) bool {
	var phone, lid string
	for _, row := range rows {
		if row.Phone != "" {
			if phone != "" && phone != row.Phone {
				return false
			}
			phone = row.Phone
		}
		if row.LID != "" {
			if lid != "" && lid != row.LID {
				return false
			}
			lid = row.LID
		}
	}
	return true
}

func sortNamed(rows []store.NamedContact) {
	slices.SortFunc(rows, func(a, b store.NamedContact) int {
		if c := strings.Compare(a.Phone, b.Phone); c != 0 {
			return c
		}
		return strings.Compare(a.LID, b.LID)
	})
}

// onStream keeps a book batch the stream took, by address, for `overtaken`: its names and
// its clears both say where the person stands, and a rename older than either would take
// the client back. Batches add to what earlier books of the same account left while the
// queue has not emptied, a later entry for an address taking the earlier one's place, so a
// clear the first book sent is not forgotten by a second book that, rightly, says nothing
// more about the person.
func (s *Session) onStream(generation uint64, batch []contactUpdate) {
	s.contacts.mu.Lock()
	defer s.contacts.mu.Unlock()
	if s.contacts.shown == nil || s.contacts.shownGeneration != generation {
		s.contacts.shown, s.contacts.shownGeneration = make(map[string]*contactUpdate, 2*len(batch)), generation
	}
	for i := range batch {
		for _, key := range partyKeys(&batch[i].Party) {
			s.contacts.shown[key] = &batch[i]
		}
	}
}

// readAddressBook is every contact the store holds a saved name for, one entry per person.
func (s *Session) readAddressBook() ([]contactUpdate, bool) {
	contacts, readable := s.contactStore()
	if !readable {
		// No account, so no book: the claim drops whatever would have been published.
		return nil, true
	}
	reading, done := context.WithTimeout(s.ctx, s.storeLimit)
	all, err := contacts.GetAllContacts(reading)
	done()
	if err != nil {
		s.log.Warn().Err(err).Msg("could not read the address book a full sync wrote")
		return nil, false
	}
	// In a fixed order, so the batches are the same whichever way the map iterates, and
	// numbers before LIDs, so a person filed under both is named by the row the phone
	// shows -- the same order a resolve reads them in.
	saved := make([]waTypes.JID, 0, len(all))
	for jid, contact := range all {
		// The table also holds everybody this account has only met, under their push
		// name. Those are not in the address book.
		if savedNameOf(contact.FirstName, contact.FullName) != "" {
			saved = append(saved, jid)
		}
	}
	slices.SortFunc(saved, func(a, b waTypes.JID) int {
		if a.Server != b.Server {
			return strings.Compare(b.Server, a.Server) // s.whatsapp.net before lid
		}
		return strings.Compare(a.User, b.User)
	})

	book := make([]contactUpdate, 0, len(saved))
	seen := make(map[string]bool, len(saved))
	for _, jid := range saved {
		looking, done := s.looking()
		named := s.addresses(looking, jid)
		done()
		if named.Phone == "" && named.LID == "" {
			continue
		}
		// A person this account knows by both addresses can have a row under each.
		keys := partyKeys(&named)
		if slices.ContainsFunc(keys, func(key string) bool { return seen[key] }) {
			continue
		}
		for _, key := range keys {
			seen[key] = true
		}
		contact := all[jid]
		named.SavedName = savedNameOf(contact.FirstName, contact.FullName)
		book = append(book, updateOf(&named))
	}
	return book, true
}

// partyKeys are the addresses a party is known by, one key per namespace it carries.
func partyKeys(named *protocol.Party) []string {
	var keys []string
	if named.Phone != "" {
		keys = append(keys, "phone:"+named.Phone)
	}
	if named.LID != "" {
		keys = append(keys, "lid:"+named.LID)
	}
	return keys
}

// inBook is a change the book shows as it left the person: a name, under one of the
// person's addresses.
func inBook(update *contactUpdate, shows map[string]*contactUpdate) bool {
	if update.SavedName == nil {
		return false
	}
	for _, key := range partyKeys(&update.Party) {
		if entry, listed := shows[key]; listed && *entry.SavedName == *update.SavedName && samePerson(&update.Party, &entry.Party) {
			return true
		}
	}
	return false
}

// disagree is two parties that name different people under one namespace: two numbers,
// or two LIDs.
func disagree(a, b *protocol.Party) bool {
	differ := func(x, y string) bool { return x != "" && y != "" && x != y }
	return differ(a.Phone, b.Phone) || differ(a.LID, b.LID)
}

// samePerson is two parties that share an address and do not disagree on the other. A
// number handed to somebody else, or a LID seen with a number that is not this one, is two
// people, and one's change says nothing about the other.
func samePerson(a, b *protocol.Party) bool {
	samePhone := a.Phone != "" && a.Phone == b.Phone
	sameLID := a.LID != "" && a.LID == b.LID
	if !samePhone && !sameLID {
		return false
	}
	return !disagree(a, b)
}

// overtaken is a change whose own row in the store holds another name by the time it is
// published, and that something later shows the same person past. whatsmeow writes every
// change of a patch before it reports the first, so the row can hold a later change of the
// same address, reported after this one and queued behind it: published first, this one
// would show the client a name the person no longer has. A store that does not answer
// publishes the change as it is.
//
// The row alone is not enough (#457): a patch that hands a number from one holder to the
// next writes the second holder's name into the number's row before the first holder's
// change goes out, and the change is the client's only word about the first holder. So it
// goes only when a change behind it in the queue is the same person, or when the last book
// on the stream showed the same person under the name the row holds now.
func (s *Session) overtaken(job *contactJob) bool {
	contacts, readable := s.contactStore()
	if !readable || job.under.IsEmpty() {
		return false
	}
	ctx, done := context.WithTimeout(s.ctx, s.storeLimit)
	defer done()
	row, err := contacts.GetContact(ctx, job.under)
	if err != nil {
		return false
	}
	said := ""
	if job.update.SavedName != nil {
		said = *job.update.SavedName
	}
	if savedNameOf(row.FirstName, row.FullName) == said {
		return false
	}
	return s.movedPast(job, savedNameOf(row.FirstName, row.FullName), s.stillTheirs(job))
}

// stillTheirs is whether the row a change was filed under still belongs to the person it
// named: the address it arrived on still pairs with them, and their LID, when they have
// one, has not since been seen with another number.
func (s *Session) stillTheirs(job *contactJob) bool {
	party := &job.update.Party
	looking, finished := s.looking()
	defer finished()
	now := s.addresses(looking, job.under)
	if !samePerson(party, &now) {
		return false
	}
	if party.LID == "" {
		return true
	}
	byLID := s.addresses(looking, waTypes.NewJID(party.LID, waTypes.HiddenUserServer))
	return samePerson(party, &byLID)
}

// movedPast is a change the queue or the last book shows the same person past: a change of
// theirs behind it, or a book entry for them with the name their row holds now. A change
// behind it from another account needs no check: this one is then of an account the
// session no longer has, and the claim refuses it either way.
//
// The book counts only while the row is still theirs (rowIsTheirs). A book read after a
// patch wrote a number's new holder into its row, and before the new LID was reported,
// shows that name under the previous holder: once the number is known to be somebody
// else's, the entry is about the row, not about this person. The same holds for a change
// behind it whose report named the number alone, which is the next holder's as much as
// theirs whatever LID the session had paired with the number when it was queued.
func (s *Session) movedPast(job *contactJob, current string, rowIsTheirs bool) bool {
	s.contacts.mu.Lock()
	defer s.contacts.mu.Unlock()
	party := &job.update.Party
	for i := 1; i < len(s.contacts.jobs); i++ {
		later := &s.contacts.jobs[i]
		byNumberAlone := party.LID != "" && !later.reportedLID
		if !later.book && samePerson(party, &later.update.Party) && (!byNumberAlone || rowIsTheirs) {
			return true
		}
	}
	if !rowIsTheirs || s.contacts.shownGeneration != job.generation {
		return false
	}
	for _, key := range partyKeys(party) {
		entry, listed := s.contacts.shown[key]
		if !listed {
			continue
		}
		shown := ""
		if entry.SavedName != nil {
			shown = *entry.SavedName
		}
		if shown == current && samePerson(party, &entry.Party) {
			return true
		}
	}
	return false
}

func updateOf(named *protocol.Party) contactUpdate {
	update := contactUpdate{Party: *named}
	if named.SavedName != "" {
		name := named.SavedName
		update.SavedName = &name
	}
	return update
}

// publishSettled queues an emission and waits for the publisher to say whether it reached
// the stream. It runs off whatsmeow's dispatch, so it waits for room as long as it takes;
// the session ending is its way out.
func (s *Session) publishSettled(eventType protocol.EventType, payload any, learned int64, claim func() bool) bool {
	body, err := json.Marshal(payload)
	if err != nil {
		s.log.Error().Err(err).Str("type", string(eventType)).Msg("failed to render an event payload")
		return false
	}
	settled := make(chan error, 1)
	emission := engine.Emission{
		Type: eventType, Payload: body, At: learned,
		Settle: func(err error) { settled <- err },
		Claim:  claim,
	}
	depth := len(s.inbox)
	began := time.Now()
	select {
	case s.inbox <- pending{event: emission}:
		s.queued(time.Since(began), depth)
	case <-s.done:
		return false
	}
	select {
	case err := <-settled:
		if err != nil {
			s.log.Warn().Err(err).Str("type", string(eventType)).
				Msg("keeping a contact change for the next connection, the publish failed")
			return false
		}
		return true
	case <-s.done:
		return false
	}
}
