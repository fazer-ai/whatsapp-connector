package store

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/util/keys"
)

// ErrNotOwned is what every write answers with once the session it belongs to is no
// longer this instance's.
//
// An error rather than a silent drop: whatsmeow decides what to do with a store it
// cannot write, and for the Signal paths that decision is to fail the message rather
// than carry on with state it could not save. Which is right. A message that fails here
// is one WhatsApp sends again, to whoever owns the session now.
var ErrNotOwned = errors.New("store: the session is no longer owned by this instance")

// Fence is what an instance holds while it owns a session, and drops when it stops.
//
// `AGENTS.md` invariant 1 says losing the lease disconnects the socket and fences the
// store writes. The socket half is the layer above; this is the other one.
//
// Cancelling the session's context does most of it already, and cheaply: whatsmeow hands
// that context to every node handler, and `database/sql` refuses a statement on a
// cancelled one. What it does not do is cover the work whatsmeow deliberately detaches --
// `context.WithoutCancel` appears five times in the library, and two of those write:
// everything a history sync stores, and the app-state sync keys a key share brings. Those
// are the writes that cost the most when they land late, because state a peer has moved
// on from is state the next message is decrypted against.
//
// So the fence is asked per write rather than per context, and the two overlap on
// purpose.
//
// It asks two questions, because "this instance has stopped owning the session" and
// "this instance knows it has" are not the same moment. Drop covers the second: an
// instance that has been told, or has decided, stops writing at once. The lease covers
// the first, and it is the wider of the two -- a lease runs out in Redis and a peer takes
// the account while the old owner carries on until its next renewal tells it otherwise,
// and inside that window both instances believe they are the owner. The writes of the
// one that is wrong land on top of what the new one has learned, which for the Signal
// state is what the next message is decrypted against.
//
// The lease answers that from local state alone, without asking Redis: it was renewed at
// a known moment, for a known TTL, so an instance can tell that its own claim has run out
// before anybody tells it. Which is what the publish path already does before writing an
// event (see Session.stillOwned); this is the same question asked of the store.
type Fence struct {
	dropped atomic.Bool
	// owned is the lease as arbiter: still valid, or run out while nobody was looking.
	owned func() bool
}

// NewFence returns the fence one session's writes stand behind.
//
// owned is not optional, and there is no zero value that works: a fence with nothing to
// ask has only this instance's own belief to go on, which is the half of the question
// that misses a lease already lost. Where nothing competes for the session, say so with
// a function that answers true.
func NewFence(owned func() bool) *Fence {
	return &Fence{owned: owned}
}

// Drop fences every write from here on. It is idempotent: a session can be closed by its
// owner and by a lease it lost at the same time.
func (f *Fence) Drop() { f.dropped.Store(true) }

// Dropped reports whether the fence is down, for a caller that would rather not start
// work it cannot finish.
func (f *Fence) Dropped() bool { return f.dropped.Load() }

// held is what every fenced write asks first.
func (f *Fence) held() error {
	if f.dropped.Load() || !f.owned() {
		return ErrNotOwned
	}
	return nil
}

// Fenced puts the fence in front of every write the device can make, and returns the same
// device.
//
// The same one, mutated, and not a copy: whatsmeow fills a device in as pairing proceeds
// -- the JID, the account signature, the push name -- and hands the same pointer back to
// `PutDevice`. A copy would take those writes somewhere nobody reads.
//
// Reads are left alone. A session that has lost its lease reading its own keys costs
// nothing and stops nothing; it is the writing that lands on a peer.
func Fenced(device *store.Device, fence *Fence) *store.Device {
	device.Identities = fencedIdentities{device.Identities, fence}
	device.Sessions = fencedSessions{device.Sessions, fence}
	device.PreKeys = fencedPreKeys{device.PreKeys, fence}
	device.SenderKeys = fencedSenderKeys{device.SenderKeys, fence}
	device.AppStateKeys = fencedAppStateKeys{device.AppStateKeys, fence}
	device.AppState = fencedAppState{device.AppState, fence}
	device.Contacts = serialContacts{ContactStore: fencedContacts{device.Contacts, fence}, cache: make(chan struct{}, 1)}
	device.ChatSettings = fencedChatSettings{device.ChatSettings, fence}
	device.MsgSecrets = fencedMsgSecrets{device.MsgSecrets, fence}
	device.PrivacyTokens = fencedPrivacyTokens{device.PrivacyTokens, fence}
	device.NCTSalt = fencedNCTSalt{device.NCTSalt, fence}
	device.EventBuffer = fencedEventBuffer{device.EventBuffer, fence}
	device.LIDs = fencedLIDs{device.LIDs, fence}
	device.Container = fencedContainer{device.Container, fence}
	return device
}

// Each of the below embeds the store it stands in front of, so a read passes straight
// through, and overrides every method that writes. Embedding is what keeps this to the
// writes; `TestEveryWriteIsFenced` is what stops a write added by a later whatsmeow
// passing through with them.
//
// Every answer one of them gives, the refusal and the store's own, goes through
// `witnessed`, which is how a caller whatsmeow does not tell learns that a write failed
// (see Writes).

type fencedIdentities struct {
	store.IdentityStore
	fence *Fence
}

func (f fencedIdentities) PutIdentity(ctx context.Context, address string, key [32]byte) error {
	if err := f.fence.held(); err != nil {
		return witnessed(ctx, err)
	}
	return witnessed(ctx, f.IdentityStore.PutIdentity(ctx, address, key))
}

func (f fencedIdentities) DeleteAllIdentities(ctx context.Context, phone string) error {
	if err := f.fence.held(); err != nil {
		return witnessed(ctx, err)
	}
	return witnessed(ctx, f.IdentityStore.DeleteAllIdentities(ctx, phone))
}

func (f fencedIdentities) DeleteIdentity(ctx context.Context, address string) error {
	if err := f.fence.held(); err != nil {
		return witnessed(ctx, err)
	}
	return witnessed(ctx, f.IdentityStore.DeleteIdentity(ctx, address))
}

type fencedSessions struct {
	store.SessionStore
	fence *Fence
}

func (f fencedSessions) PutSession(ctx context.Context, address string, session []byte) error {
	if err := f.fence.held(); err != nil {
		return witnessed(ctx, err)
	}
	return witnessed(ctx, f.SessionStore.PutSession(ctx, address, session))
}

func (f fencedSessions) PutManySessions(ctx context.Context, sessions map[string][]byte) error {
	if err := f.fence.held(); err != nil {
		return witnessed(ctx, err)
	}
	return witnessed(ctx, f.SessionStore.PutManySessions(ctx, sessions))
}

func (f fencedSessions) DeleteAllSessions(ctx context.Context, phone string) error {
	if err := f.fence.held(); err != nil {
		return witnessed(ctx, err)
	}
	return witnessed(ctx, f.SessionStore.DeleteAllSessions(ctx, phone))
}

func (f fencedSessions) DeleteSession(ctx context.Context, address string) error {
	if err := f.fence.held(); err != nil {
		return witnessed(ctx, err)
	}
	return witnessed(ctx, f.SessionStore.DeleteSession(ctx, address))
}

func (f fencedSessions) MigratePNToLID(ctx context.Context, pn, lid types.JID) error {
	if err := f.fence.held(); err != nil {
		return witnessed(ctx, err)
	}
	return witnessed(ctx, f.SessionStore.MigratePNToLID(ctx, pn, lid))
}

type fencedPreKeys struct {
	store.PreKeyStore
	fence *Fence
}

// GetOrGenPreKeys and GenOnePreKey read their name and write anyway: what is not there is
// generated and stored. Fenced with the rest, because a key this instance minted and a
// peer never sees is a key the next handshake is answered with and cannot be.

func (f fencedPreKeys) GetOrGenPreKeys(ctx context.Context, count uint32) ([]*keys.PreKey, error) {
	if err := f.fence.held(); err != nil {
		return nil, witnessed(ctx, err)
	}
	generated, err := f.PreKeyStore.GetOrGenPreKeys(ctx, count)
	return generated, witnessed(ctx, err)
}

func (f fencedPreKeys) GenOnePreKey(ctx context.Context) (*keys.PreKey, error) {
	if err := f.fence.held(); err != nil {
		return nil, witnessed(ctx, err)
	}
	key, err := f.PreKeyStore.GenOnePreKey(ctx)
	return key, witnessed(ctx, err)
}

func (f fencedPreKeys) RemovePreKey(ctx context.Context, id uint32) error {
	if err := f.fence.held(); err != nil {
		return witnessed(ctx, err)
	}
	return witnessed(ctx, f.PreKeyStore.RemovePreKey(ctx, id))
}

func (f fencedPreKeys) MarkPreKeysAsUploaded(ctx context.Context, upToID uint32) error {
	if err := f.fence.held(); err != nil {
		return witnessed(ctx, err)
	}
	return witnessed(ctx, f.PreKeyStore.MarkPreKeysAsUploaded(ctx, upToID))
}

type fencedSenderKeys struct {
	store.SenderKeyStore
	fence *Fence
}

func (f fencedSenderKeys) PutSenderKey(ctx context.Context, group, user string, session []byte) error {
	if err := f.fence.held(); err != nil {
		return witnessed(ctx, err)
	}
	return witnessed(ctx, f.SenderKeyStore.PutSenderKey(ctx, group, user, session))
}

type fencedAppStateKeys struct {
	store.AppStateSyncKeyStore
	fence *Fence
}

func (f fencedAppStateKeys) PutAppStateSyncKey(ctx context.Context, id []byte, key store.AppStateSyncKey) error {
	if err := f.fence.held(); err != nil {
		return witnessed(ctx, err)
	}
	return witnessed(ctx, f.AppStateSyncKeyStore.PutAppStateSyncKey(ctx, id, key))
}

type fencedAppState struct {
	store.AppStateStore
	fence *Fence
}

//nolint:gocritic // the signature is whatsmeow's AppStateStore; a pointer would not implement it
func (f fencedAppState) PutAppStateVersion(ctx context.Context, name string, version uint64, hash [128]byte) error {
	if err := f.fence.held(); err != nil {
		return witnessed(ctx, err)
	}
	return witnessed(ctx, f.AppStateStore.PutAppStateVersion(ctx, name, version, hash))
}

func (f fencedAppState) DeleteAppStateVersion(ctx context.Context, name string) error {
	if err := f.fence.held(); err != nil {
		return witnessed(ctx, err)
	}
	return witnessed(ctx, f.AppStateStore.DeleteAppStateVersion(ctx, name))
}

func (f fencedAppState) PutAppStateMutationMACs(ctx context.Context, name string, version uint64, mutations []store.AppStateMutationMAC) error {
	if err := f.fence.held(); err != nil {
		return witnessed(ctx, err)
	}
	return witnessed(ctx, f.AppStateStore.PutAppStateMutationMACs(ctx, name, version, mutations))
}

func (f fencedAppState) DeleteAppStateMutationMACs(ctx context.Context, name string, indexMACs [][]byte) error {
	if err := f.fence.held(); err != nil {
		return witnessed(ctx, err)
	}
	return witnessed(ctx, f.AppStateStore.DeleteAppStateMutationMACs(ctx, name, indexMACs))
}

type fencedContacts struct {
	store.ContactStore
	fence *Fence
}

func (f fencedContacts) PutPushName(ctx context.Context, user types.JID, pushName string) (changed bool, previous string, err error) {
	if err := f.fence.held(); err != nil {
		return false, "", witnessed(ctx, err)
	}
	changed, previous, err = f.ContactStore.PutPushName(ctx, user, pushName)
	return changed, previous, witnessed(ctx, err)
}

func (f fencedContacts) PutBusinessName(ctx context.Context, user types.JID, businessName string) (changed bool, previous string, err error) {
	if err := f.fence.held(); err != nil {
		return false, "", witnessed(ctx, err)
	}
	changed, previous, err = f.ContactStore.PutBusinessName(ctx, user, businessName)
	return changed, previous, witnessed(ctx, err)
}

func (f fencedContacts) PutContactName(ctx context.Context, user types.JID, fullName, firstName string) error {
	if err := f.fence.held(); err != nil {
		return witnessed(ctx, err)
	}
	return witnessed(ctx, f.ContactStore.PutContactName(ctx, user, fullName, firstName))
}

func (f fencedContacts) PutAllContactNames(ctx context.Context, contacts []store.ContactEntry) error {
	if err := f.fence.held(); err != nil {
		return witnessed(ctx, err)
	}
	return witnessed(ctx, f.ContactStore.PutAllContactNames(ctx, contacts))
}

func (f fencedContacts) PutManyRedactedPhones(ctx context.Context, entries []store.RedactedPhoneEntry) error {
	if err := f.fence.held(); err != nil {
		return witnessed(ctx, err)
	}
	return witnessed(ctx, f.ContactStore.PutManyRedactedPhones(ctx, entries))
}

// serialContacts takes one call at a time into whatsmeow's contact store. Its GetContact
// copies the cached entry after releasing the cache's lock, and every write updates that
// entry in place under the lock, so a read on one goroutine and a write on another race
// on the entry's strings: a session reading a contact while the dispatch files a change.
// Holding both ends here costs nothing the store does not already pay, since it takes its
// own lock around every one of these calls. Measured on the 2026-12-02 pin
// (sqlstore/store.go, GetContact); TestAContactReadDoesNotRaceAWrite fails under -race
// without it.
type serialContacts struct {
	store.ContactStore
	// cache holds one token: taken for a call, put back after it. A channel rather than a
	// mutex so a caller gives up when its context does, instead of waiting out a bulk
	// write stalled on the database.
	cache chan struct{}
}

// take waits for the store, or for ctx to end. A write that gives up here is a write that
// did not land, and goes through witnessed like one the store refused (#457): a caller
// watching its writes would otherwise confirm what was never filed.
func (s serialContacts) take(ctx context.Context) error {
	select {
	case s.cache <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s serialContacts) give() { <-s.cache }

func (s serialContacts) GetContact(ctx context.Context, user types.JID) (types.ContactInfo, error) {
	if err := s.take(ctx); err != nil {
		return types.ContactInfo{}, err
	}
	defer s.give()
	return s.ContactStore.GetContact(ctx, user)
}

func (s serialContacts) PutPushName(ctx context.Context, user types.JID, pushName string) (changed bool, previous string, err error) {
	if err := s.take(ctx); err != nil {
		return false, "", witnessed(ctx, err)
	}
	defer s.give()
	return s.ContactStore.PutPushName(ctx, user, pushName)
}

func (s serialContacts) PutBusinessName(ctx context.Context, user types.JID, businessName string) (changed bool, previous string, err error) {
	if err := s.take(ctx); err != nil {
		return false, "", witnessed(ctx, err)
	}
	defer s.give()
	return s.ContactStore.PutBusinessName(ctx, user, businessName)
}

func (s serialContacts) PutContactName(ctx context.Context, user types.JID, fullName, firstName string) error {
	if err := s.take(ctx); err != nil {
		return witnessed(ctx, err)
	}
	defer s.give()
	return s.ContactStore.PutContactName(ctx, user, fullName, firstName)
}

func (s serialContacts) PutAllContactNames(ctx context.Context, contacts []store.ContactEntry) error {
	if err := s.take(ctx); err != nil {
		return witnessed(ctx, err)
	}
	defer s.give()
	return s.ContactStore.PutAllContactNames(ctx, contacts)
}

func (s serialContacts) PutManyRedactedPhones(ctx context.Context, entries []store.RedactedPhoneEntry) error {
	if err := s.take(ctx); err != nil {
		return witnessed(ctx, err)
	}
	defer s.give()
	return s.ContactStore.PutManyRedactedPhones(ctx, entries)
}

type fencedChatSettings struct {
	store.ChatSettingsStore
	fence *Fence
}

func (f fencedChatSettings) PutMutedUntil(ctx context.Context, chat types.JID, mutedUntil time.Time) error {
	if err := f.fence.held(); err != nil {
		return witnessed(ctx, err)
	}
	return witnessed(ctx, f.ChatSettingsStore.PutMutedUntil(ctx, chat, mutedUntil))
}

func (f fencedChatSettings) PutPinned(ctx context.Context, chat types.JID, pinned bool) error {
	if err := f.fence.held(); err != nil {
		return witnessed(ctx, err)
	}
	return witnessed(ctx, f.ChatSettingsStore.PutPinned(ctx, chat, pinned))
}

func (f fencedChatSettings) PutArchived(ctx context.Context, chat types.JID, archived bool) error {
	if err := f.fence.held(); err != nil {
		return witnessed(ctx, err)
	}
	return witnessed(ctx, f.ChatSettingsStore.PutArchived(ctx, chat, archived))
}

func (f fencedChatSettings) PutWASARootSecretID(ctx context.Context, chat types.JID, id types.MessageID) error {
	if err := f.fence.held(); err != nil {
		return witnessed(ctx, err)
	}
	return witnessed(ctx, f.ChatSettingsStore.PutWASARootSecretID(ctx, chat, id))
}

type fencedMsgSecrets struct {
	store.MsgSecretStore
	fence *Fence
}

func (f fencedMsgSecrets) PutMessageSecrets(ctx context.Context, inserts []store.MessageSecretInsert) error {
	if err := f.fence.held(); err != nil {
		return witnessed(ctx, err)
	}
	return witnessed(ctx, f.MsgSecretStore.PutMessageSecrets(ctx, inserts))
}

func (f fencedMsgSecrets) PutMessageSecret(ctx context.Context, chat, sender types.JID, id types.MessageID, secret []byte) error {
	if err := f.fence.held(); err != nil {
		return witnessed(ctx, err)
	}
	return witnessed(ctx, f.MsgSecretStore.PutMessageSecret(ctx, chat, sender, id, secret))
}

type fencedPrivacyTokens struct {
	store.PrivacyTokenStore
	fence *Fence
}

func (f fencedPrivacyTokens) PutPrivacyTokens(ctx context.Context, tokens ...store.PrivacyToken) error {
	if err := f.fence.held(); err != nil {
		return witnessed(ctx, err)
	}
	return witnessed(ctx, f.PrivacyTokenStore.PutPrivacyTokens(ctx, tokens...))
}

func (f fencedPrivacyTokens) DeleteExpiredPrivacyTokens(ctx context.Context, cutoff time.Time) (int64, error) {
	if err := f.fence.held(); err != nil {
		return 0, witnessed(ctx, err)
	}
	n, err := f.PrivacyTokenStore.DeleteExpiredPrivacyTokens(ctx, cutoff)
	return n, witnessed(ctx, err)
}

type fencedNCTSalt struct {
	store.NCTSaltStore
	fence *Fence
}

func (f fencedNCTSalt) PutNCTSalt(ctx context.Context, salt []byte) error {
	if err := f.fence.held(); err != nil {
		return witnessed(ctx, err)
	}
	return witnessed(ctx, f.NCTSaltStore.PutNCTSalt(ctx, salt))
}

func (f fencedNCTSalt) DeleteNCTSalt(ctx context.Context) error {
	if err := f.fence.held(); err != nil {
		return witnessed(ctx, err)
	}
	return witnessed(ctx, f.NCTSaltStore.DeleteNCTSalt(ctx))
}

type fencedEventBuffer struct {
	store.EventBuffer
	fence *Fence
}

func (f fencedEventBuffer) PutBufferedEvent(ctx context.Context, ciphertextHash [32]byte, plaintext []byte, serverTimestamp time.Time) error {
	if err := f.fence.held(); err != nil {
		return witnessed(ctx, err)
	}
	return witnessed(ctx, f.EventBuffer.PutBufferedEvent(ctx, ciphertextHash, plaintext, serverTimestamp))
}

// DoDecryptionTxn runs its callback inside a transaction, and what that callback does is
// write. Refused whole rather than entered and rolled back: whatsmeow reads a failure here
// as a message it could not decrypt, which is the right answer for a session this instance
// no longer runs.
func (f fencedEventBuffer) DoDecryptionTxn(ctx context.Context, fn func(context.Context) error) error {
	if err := f.fence.held(); err != nil {
		return witnessed(ctx, err)
	}
	return witnessed(ctx, f.EventBuffer.DoDecryptionTxn(ctx, fn))
}

func (f fencedEventBuffer) ClearBufferedEventPlaintext(ctx context.Context, ciphertextHash [32]byte) error {
	if err := f.fence.held(); err != nil {
		return witnessed(ctx, err)
	}
	return witnessed(ctx, f.EventBuffer.ClearBufferedEventPlaintext(ctx, ciphertextHash))
}

func (f fencedEventBuffer) DeleteOldBufferedHashes(ctx context.Context) error {
	if err := f.fence.held(); err != nil {
		return witnessed(ctx, err)
	}
	return witnessed(ctx, f.EventBuffer.DeleteOldBufferedHashes(ctx))
}

func (f fencedEventBuffer) AddOutgoingEvent(ctx context.Context, chatJID types.JID, id types.MessageID, format string, plaintext []byte) error {
	if err := f.fence.held(); err != nil {
		return witnessed(ctx, err)
	}
	return witnessed(ctx, f.EventBuffer.AddOutgoingEvent(ctx, chatJID, id, format, plaintext))
}

func (f fencedEventBuffer) DeleteOldOutgoingEvents(ctx context.Context) error {
	if err := f.fence.held(); err != nil {
		return witnessed(ctx, err)
	}
	return witnessed(ctx, f.EventBuffer.DeleteOldOutgoingEvents(ctx))
}

type fencedLIDs struct {
	store.LIDStore
	fence *Fence
}

func (f fencedLIDs) PutManyLIDMappings(ctx context.Context, mappings []store.LIDMapping) error {
	if err := f.fence.held(); err != nil {
		return witnessed(ctx, err)
	}
	return witnessed(ctx, f.LIDStore.PutManyLIDMappings(ctx, mappings))
}

func (f fencedLIDs) PutLIDMapping(ctx context.Context, lid, jid types.JID) error {
	if err := f.fence.held(); err != nil {
		return witnessed(ctx, err)
	}
	return witnessed(ctx, f.LIDStore.PutLIDMapping(ctx, lid, jid))
}

type fencedContainer struct {
	store.DeviceContainer
	fence *Fence
}

// PutDevice is also where the fence would take itself off, if it did not put itself back.
//
// A device that has never been saved carries no stores at all, and whatsmeow installs them
// the first time it is written: `sqlstore.Container.PutDevice` calls `initializeDevice`,
// which sets every store field, the LID map and the container itself, over whatever was
// there. So the save that ends a pairing replaces the whole fence with the raw stores, and
// the account that just paired spends the rest of the session unfenced -- the one kind of
// session where losing it would be least noticed, since nothing about it looks different.
//
// Only when the initialisation actually happened. Every later save finds the device already
// initialised and changes none of them, and re-wrapping there would put a fence in front of
// a fence on every write the device ever makes.
func (f fencedContainer) PutDevice(ctx context.Context, device *store.Device) error {
	if err := f.fence.held(); err != nil {
		return witnessed(ctx, err)
	}
	fresh := !device.Initialized
	err := f.DeviceContainer.PutDevice(ctx, device)
	if fresh && device.Initialized {
		Fenced(device, f.fence)
	}
	return witnessed(ctx, err)
}

func (f fencedContainer) DeleteDevice(ctx context.Context, device *store.Device) error {
	if err := f.fence.held(); err != nil {
		return witnessed(ctx, err)
	}
	return witnessed(ctx, f.DeviceContainer.DeleteDevice(ctx, device))
}
