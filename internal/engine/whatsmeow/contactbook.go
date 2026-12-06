package whatsmeow

import (
	"context"
	"slices"
	"strings"

	"go.mau.fi/whatsmeow/appstate"
	waTypes "go.mau.fi/whatsmeow/types"
	waEvents "go.mau.fi/whatsmeow/types/events"

	"github.com/fazer-ai/whatsapp-connector/internal/protocol"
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

// savedNameFromStore fills in the name the address book has for a party, asking both of
// its addresses. A store that will not answer leaves the party without it: the name is an
// annotation, and nothing that names a party fails for want of one.
//
// Bounded here rather than by the caller, because some callers hand in a context with no
// deadline at all: a group creation renders the group it made with the command's own, and
// a store stalled at that moment would hold the account's executor for good.
func (s *Session) savedNameFromStore(ctx context.Context, named *protocol.Party) {
	client := s.current()
	if client == nil || client.Store == nil || client.Store.Contacts == nil {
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
		contact, err := client.Store.Contacts.GetContact(ctx, jid)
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

// contactChanged publishes one contact the phone saved, renamed or emptied (#433).
//
// whatsmeow suppresses these during a full sync, so one marked as coming from one is
// left to the batch the sync's completion publishes: published here as well, it would go
// out twice.
func (s *Session) contactChanged(event *waEvents.Contact) {
	if event.FromFullSync {
		return
	}
	jids := []waTypes.JID{event.JID}
	if lid, err := waTypes.ParseJID(event.Action.GetLidJID()); err == nil && !lid.IsEmpty() {
		jids = append(jids, lid)
	}
	looking, done := s.looking()
	defer done()
	named := s.party(looking, jids...)
	if named.Phone == "" && named.LID == "" {
		return
	}
	// The action is the news, and the store is only as current as whatsmeow's write of
	// it: a party read from the store could carry the name this action replaces.
	named.SavedName = savedNameOf(event.Action.GetFirstName(), event.Action.GetFullName())
	s.publishContacts([]contactUpdate{updateOf(&named)})
}

// addressBookSynced publishes the whole address book after a full sync of the patch that
// carries it. whatsmeow writes the snapshot to the store without an event per contact, so
// the store is the only place to read it from, and it is complete by the time the sync is
// reported done.
func (s *Session) addressBookSynced(event *waEvents.AppStateSyncComplete) {
	if event.Name != appstate.WAPatchCriticalUnblockLow {
		return
	}
	client := s.current()
	if client == nil || client.Store == nil || client.Store.Contacts == nil {
		return
	}
	reading, done := context.WithTimeout(s.ctx, s.storeLimit)
	all, err := client.Store.Contacts.GetAllContacts(reading)
	done()
	if err != nil {
		s.log.Warn().Err(err).Msg("could not read the address book a full sync wrote")
		return
	}
	// In a fixed order, so the batches are the same whichever way the map iterates.
	saved := make([]waTypes.JID, 0, len(all))
	for jid, contact := range all {
		// The table also holds everybody this account has only met, under their push
		// name. Those are not in the address book.
		if savedNameOf(contact.FirstName, contact.FullName) != "" {
			saved = append(saved, jid)
		}
	}
	slices.SortFunc(saved, func(a, b waTypes.JID) int { return strings.Compare(a.String(), b.String()) })

	batch := make([]contactUpdate, 0, min(len(saved), addressBookBatch))
	for _, jid := range saved {
		looking, done := s.looking()
		named := s.party(looking, jid)
		done()
		if named.Phone == "" && named.LID == "" {
			continue
		}
		contact := all[jid]
		named.SavedName = savedNameOf(contact.FirstName, contact.FullName)
		batch = append(batch, updateOf(&named))
		if len(batch) == addressBookBatch {
			s.publishContacts(batch)
			batch = make([]contactUpdate, 0, addressBookBatch)
		}
	}
	if len(batch) > 0 {
		s.publishContacts(batch)
	}
}

func updateOf(named *protocol.Party) contactUpdate {
	update := contactUpdate{Party: *named}
	if named.SavedName != "" {
		name := named.SavedName
		update.SavedName = &name
	}
	return update
}

// publishContacts queues one `contact.updated` without holding whatsmeow's dispatch,
// which is where app-state events arrive: nothing at WhatsApp sends a contact change
// again, so it is not dropped for want of room the way a moment is, and an acknowledgement
// withheld would buy no redelivery.
func (s *Session) publishContacts(contacts []contactUpdate) {
	s.emitEnd(protocol.EventContactUpdated, contactUpdated{Contacts: contacts})
}
