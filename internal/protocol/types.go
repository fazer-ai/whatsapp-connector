package protocol

import "encoding/json"

// EventType is the discriminator of an event frame. The set is closed: an unknown
// type means the peer speaks a newer protocol and the frame must be skipped, not
// guessed at.
type EventType string

// Every event type in the contract, grouped as the catalog groups them.
const (
	EventSessionState          EventType = "session.state"
	EventSessionLoggedOut      EventType = "session.logged_out"
	EventSessionStreamReplaced EventType = "session.stream_replaced"
	EventSessionTemporaryBan   EventType = "session.temporary_ban"
	EventSessionClientOutdated EventType = "session.client_outdated"
	EventSessionConnectFailure EventType = "session.connect_failure"
	// The replay of what a session missed while it was down, bracketed by a preview and
	// a completion. Only a backend whose library receives it can emit these.
	EventSessionOfflineSyncPreview   EventType = "session.offline_sync_preview"
	EventSessionOfflineSyncCompleted EventType = "session.offline_sync_completed"
	EventPairingQR                   EventType = "pairing.qr"
	EventPairingCode                 EventType = "pairing.code"
	EventPairingSuccess              EventType = "pairing.success"
	EventPairingError                EventType = "pairing.error"
	EventPairingPasskeyRequest       EventType = "pairing.passkey_request"
	EventPairingPasskeyConfirmation  EventType = "pairing.passkey_confirmation"
	EventMessageReceived             EventType = "message.received"
	EventMessageReceipt              EventType = "message.receipt"
	EventMessageEdited               EventType = "message.edited"
	EventMessageRevoked              EventType = "message.revoked"
	EventMessageReaction             EventType = "message.reaction"
	EventMediaDownloadFailed         EventType = "media.download_failed"
	EventCommandFailed               EventType = "command.failed"
	EventChatPresence                EventType = "chat.presence"
	EventPresenceUpdate              EventType = "presence.update"
	EventContactPictureChanged       EventType = "contact.picture_changed"
	EventContactIdentityChanged      EventType = "contact.identity_changed"
	EventContactUpdated              EventType = "contact.updated"
	EventGroupJoined                 EventType = "group.joined"
	EventGroupUpdated                EventType = "group.updated"
	EventGroupPictureChanged         EventType = "group.picture_changed"
	EventGroupActivity               EventType = "group.activity"
	EventCallOffer                   EventType = "call.offer"
	EventCallTerminate               EventType = "call.terminate"
	EventCallAnswered                EventType = "call.answered"
	EventHistorySync                 EventType = "history.sync"
	EventRaw                         EventType = "raw"
)

// CommandType is the discriminator of a command frame.
type CommandType string

// Every command type in the contract.
const (
	CommandSessionConnect          CommandType = "session.connect"
	CommandSessionDisconnect       CommandType = "session.disconnect"
	CommandSessionLogout           CommandType = "session.logout"
	CommandSessionDelete           CommandType = "session.delete"
	CommandSessionUpdate           CommandType = "session.update"
	CommandSessionStatus           CommandType = "session.status"
	CommandSessionWake             CommandType = "session.wake"
	CommandAdminPing               CommandType = "admin.ping"
	CommandPairingRequestCode      CommandType = "pairing.request_code"
	CommandPairingPasskeyResponse  CommandType = "pairing.passkey_response"
	CommandPairingPasskeyConfirm   CommandType = "pairing.passkey_confirm"
	CommandMessageSend             CommandType = "message.send"
	CommandMessageEdit             CommandType = "message.edit"
	CommandMessageRevoke           CommandType = "message.revoke"
	CommandMessageReact            CommandType = "message.react"
	CommandMessageMarkRead         CommandType = "message.mark_read"
	CommandMessageMarkUnread       CommandType = "message.mark_unread"
	CommandMessageDownloadMedia    CommandType = "message.download_media"
	CommandHistoryRequest          CommandType = "history.request"
	CommandPresenceSet             CommandType = "presence.set"
	CommandPresenceSubscribe       CommandType = "presence.subscribe"
	CommandChatPresence            CommandType = "chat.presence"
	CommandContactCheck            CommandType = "contact.check"
	CommandContactProfilePicture   CommandType = "contact.profile_picture"
	CommandContactInfo             CommandType = "contact.info"
	CommandContactResolve          CommandType = "contact.resolve"
	CommandGroupCreate             CommandType = "group.create"
	CommandGroupInfo               CommandType = "group.info"
	CommandGroupList               CommandType = "group.list"
	CommandGroupLeave              CommandType = "group.leave"
	CommandGroupParticipantsUpdate CommandType = "group.participants.update"
	CommandGroupNameSet            CommandType = "group.name.set"
	CommandGroupDescriptionSet     CommandType = "group.description.set"
	CommandGroupPhotoSet           CommandType = "group.photo.set"
	CommandGroupSettingsSet        CommandType = "group.settings.set"
	CommandGroupInviteGet          CommandType = "group.invite.get"
	CommandGroupJoinRequestsList   CommandType = "group.join_requests.list"
	CommandGroupJoinRequestsUpdate CommandType = "group.join_requests.update"
	CommandCallReject              CommandType = "call.reject"
	CommandCallAccept              CommandType = "call.accept"
	CommandCallStart               CommandType = "call.start"
	CommandCallTerminate           CommandType = "call.terminate"
)

// AllEventTypes lists every event type in the contract. Six of them have no producer
// in this build, and they are marked below: a client may match on one and never see it,
// the way it may branch on a reserved error code in errors.go. They stay in the catalog
// because some producer could emit each of them one day, and because Valid and the
// fixture test are about the contract rather than about this build's reach. A type no
// producer can ever emit is removed instead, which is how the two account limit events
// left (contract/PROTOCOL.md, under Compatibility).
var AllEventTypes = []EventType{
	EventSessionState,
	EventSessionLoggedOut,
	EventSessionStreamReplaced,
	EventSessionTemporaryBan,
	EventSessionClientOutdated,
	EventSessionConnectFailure,
	// No producer. whatsmeow already emits both (events.OfflineSyncPreview and
	// events.OfflineSyncCompleted); nothing here translates them, and no milestone is
	// waiting on it.
	EventSessionOfflineSyncPreview,
	EventSessionOfflineSyncCompleted,
	EventPairingQR,
	EventPairingCode,
	EventPairingSuccess,
	EventPairingError,
	EventPairingPasskeyRequest,
	EventPairingPasskeyConfirmation,
	EventMessageReceived,
	EventMessageReceipt,
	EventMessageEdited,
	EventMessageRevoked,
	EventMessageReaction,
	EventMediaDownloadFailed,
	EventCommandFailed,
	EventChatPresence,
	EventPresenceUpdate,
	// No producer, and each waits on the milestone its family belongs to: the contact
	// pictures and identities are M3's remainder. The group, call and history events
	// interleaved here are the exception and are marked one by one, because the
	// session's event handler publishes them now.
	EventContactPictureChanged,
	EventContactIdentityChanged,
	EventContactUpdated, // produced
	EventGroupJoined,    // produced
	EventGroupUpdated,   // produced
	EventGroupPictureChanged,
	EventGroupActivity, // produced
	EventCallOffer,     // produced
	EventCallTerminate, // produced
	EventCallAnswered,  // produced
	EventHistorySync,   // produced
	// No producer either, and this one waits on nothing: `raw` is the escape hatch for a
	// provider node the catalog has no shape for, and this connector publishes what it
	// understands or an `unsupported` placeholder instead. It is in the contract for a
	// provider that needs it.
	EventRaw,
}

// AllCommandTypes lists every command type in the contract. Two of them have no handler
// in this build and are marked below: a client that sends one is answered `unsupported`,
// which is the difference between these and the unproduced events -- a command says so at
// the time, an event that never arrives says nothing.
var AllCommandTypes = []CommandType{
	CommandSessionConnect,
	CommandSessionDisconnect,
	CommandSessionLogout,
	CommandSessionDelete,
	// No handler, and nothing to handle: the payload is an open `config` object whose
	// only named settings live in the fixture (`mark_as_read`, `presence_subscribe`) and
	// nowhere else on either side. What a session is actually configured with arrives on
	// `session.connect`.
	CommandSessionUpdate,
	CommandSessionStatus,
	CommandSessionWake,
	CommandAdminPing,
	CommandPairingRequestCode,
	CommandPairingPasskeyResponse,
	CommandPairingPasskeyConfirm,
	CommandMessageSend,
	CommandMessageEdit,
	CommandMessageRevoke,
	CommandMessageReact,
	CommandMessageMarkRead,
	CommandMessageMarkUnread,
	CommandMessageDownloadMedia,
	CommandHistoryRequest,
	CommandPresenceSet,
	CommandPresenceSubscribe,
	CommandChatPresence,
	CommandContactCheck,
	CommandContactProfilePicture,
	// No handler. `contact.resolve` answers the same `party` out of what this account was
	// already shown, without a round trip, and it is what the client calls.
	CommandContactInfo,
	CommandContactResolve,
	CommandGroupCreate,
	CommandGroupInfo,
	CommandGroupList,
	CommandGroupLeave,
	CommandGroupParticipantsUpdate,
	CommandGroupNameSet,
	CommandGroupDescriptionSet,
	CommandGroupPhotoSet,
	CommandGroupSettingsSet,
	CommandGroupInviteGet,
	CommandGroupJoinRequestsList,
	CommandGroupJoinRequestsUpdate,
	CommandCallReject,
	CommandCallAccept,
	CommandCallStart,
	CommandCallTerminate,
}

// readOnlyCommands are the commands that ask a question and change nothing. They are
// the ones a redelivery has to carry out again rather than be answered from a record:
// what a session's state was a minute ago is not what it is now, and handing back the
// old answer is worse than doing the work twice.
//
// Membership here is by type, and one command's type is not enough to place it:
// `group.invite.get` reads the invite code with `revoke` unset and rotates it when the
// field is true, so it is listed and then asked about its payload below.
var readOnlyCommands = map[CommandType]bool{
	CommandSessionStatus: true,
	CommandAdminPing:     true,
	// It writes a blob and spends a download, so it is not free -- but carrying it out
	// twice is not different from carrying it out once, and that is what this map is
	// about. Its answer is the one result in the contract that goes stale by
	// construction: a reference to a blob on one instance, good until a TTL. Remembered
	// and handed to a redelivery, it is an address that answers nothing, on the very
	// path that exists to recover an attachment. Doing the work again is cheaper than
	// that, and bounded.
	CommandMessageDownloadMedia:  true,
	CommandContactCheck:          true,
	CommandContactProfilePicture: true,
	CommandContactInfo:           true,
	CommandContactResolve:        true,
	CommandGroupInfo:             true,
	CommandGroupList:             true,
	CommandGroupInviteGet:        true,
	CommandGroupJoinRequestsList: true,
}

// ChangesSomething reports whether carrying this command out twice is different from
// carrying it out once. Everything the contract does not name as a question is assumed
// to change something, so a command added without thinking about it is deduplicated
// rather than repeated.
//
// It reads the payload rather than only the type, because `group.invite.get` is both:
// the read hands back the group's current invite code, and `revoke: true` rotates it
// first, so a redelivery of that one rotates a code nobody has seen yet and answers
// with a different one than the reply that was lost.
func (c *Command) ChangesSomething() bool {
	if !readOnlyCommands[c.Type] {
		return true
	}
	if c.Type == CommandGroupInviteGet {
		var body struct {
			Revoke bool `json:"revoke"`
		}
		// An unreadable payload is not a question. It fails on the way to the engine
		// either way, and the assumption that keeps a redelivery from repeating work
		// is the one that costs nothing when it is wrong.
		if err := json.Unmarshal(c.Payload, &body); err != nil {
			return true
		}
		return body.Revoke
	}
	return false
}

// RepeatableCommands are the commands worth carrying out again rather than answering
// from a record of the first time.
//
// Not questions -- each of them writes a node -- so they are apart from
// readOnlyCommands, and the reason is the other way round: it is not that repeating them
// is harmless, it is that *not* repeating them is not. What they set belongs to the
// socket that set it. WhatsApp forgets an account's availability and every presence
// subscription when the connection goes, and whatsmeow replays neither on the next one,
// so a redelivery that lands on a new socket and is answered from the ledger reports a
// success over a connection where nothing was done.
//
// `presence.set` was here and is not any more. It was here because the reapplication on a
// new connection reached only as far as the session that had been told, so a redelivery
// answered from the ledger reported a success over a connection where nothing was done.
// The availability is now kept where the next owner reads it (#72), and the command fails
// rather than answering when that record cannot be written -- so the ledger's answer is
// backed by something an owner after this one will act on.
//
// Taking it out fixes the other direction too. Carried out again, a redelivery of an
// older `presence.set` re-asserts the state it named: a client that set `available` and
// then `unavailable` could be put back to `available` by a redelivery of the first, with
// nothing afterwards to correct it. Answered from the ledger, the old command reports
// what it did at the time and changes nothing now.
//
// `presence.subscribe` stays, and the asymmetry is deliberate: subscriptions are not
// reapplied on a new connection -- which parties are worth watching is the client's to
// know -- so what a subscribe set really does belong to the socket that set it.
//
// `chat.presence` is deliberately in neither. Skipping it costs a typing indicator nobody
// sees, and carrying it out again long after the fact shows one that is not true -- so
// unlike a subscribe, repeating is not the safer of the two mistakes.
var RepeatableCommands = map[CommandType]bool{
	CommandPresenceSubscribe: true,
}

// ReservedCommands are the ones whose attempt is written down before the work starts, so
// that a redelivery of one whose answer never came back is answered rather than carried out
// a second time (#282).
//
// A list of what is reserved and not a list of exemptions, because the two ways of being
// wrong here cost different things and only one of them is recoverable. Reserve too little
// and a redelivery repeats an effect that already landed, which is the defect #282 names
// and which the client can see and correct. Reserve too much and the command can never run
// again under that key for as long as the record lives: a device that stays linked because
// the retry meant to finish its teardown is refused, a message that never goes out, a group
// creation whose own recovery is never reached. Three of those were found in review, each
// in a different family, which is what a list of exemptions keeps leaking. A command added
// without thinking about it is left exactly as it behaved before.
//
// What earns a place is one shape: the command fixes a value or applies a delta, so that
// running it again on top of state that has since moved writes something nobody asked for.
// A participant added or removed, a read marker set over one the user has since cleared, a
// group's name or photo put back to what it was, an invite link rotated a second time, a
// pairing code that invalidates the one the operator is typing. And one that is not a value
// but has the same cost: `call.start` rings somebody's phone, and a redelivery of one whose
// answer was lost would ring it a second time, as a new call.
//
// What is deliberately absent, with the reason:
//
//   - The sends. A resend carries the `message_id` the first attempt used and every client
//     downstream discards the repeat, which `contract/PROTOCOL.md` states as an obligation,
//     so the duplicate this would prevent does not reach anybody.
//   - `group.create`. It keeps a record of its own attempts in the store, and a retry under
//     the same key answers with the group the first one made. Reserving it puts this in
//     front of a recovery that is better than this one.
//   - The teardowns. A `session.delete` whose local cleanup failed returns an error
//     precisely so the retry finishes it, and `session.logout` the same; re-running one
//     costs nothing, because an account that is already unlinked has nothing to unlink.
//   - Everything transient: a typing indicator, a call rejection, a history request. What
//     repeating them costs is nothing, or one more request.
//   - `pairing.request_code`, although repeating it does cost something -- a second code
//     invalidates the one the operator is typing. Its write is the pairing conversation
//     itself rather than one library call, so there is nowhere to mark a failure as having
//     reached WhatsApp, and an attempt that nothing can ever keep standing is a record that
//     does nothing. Worth revisiting if that path grows a point of no return to mark.
var ReservedCommands = map[CommandType]bool{
	CommandPresenceSet:             true,
	CommandMessageMarkRead:         true,
	CommandMessageMarkUnread:       true,
	CommandGroupParticipantsUpdate: true,
	CommandGroupJoinRequestsUpdate: true,
	CommandGroupNameSet:            true,
	CommandGroupDescriptionSet:     true,
	CommandGroupPhotoSet:           true,
	CommandGroupSettingsSet:        true,
	CommandGroupInviteGet:          true,
	CommandCallStart:               true,
}

// messageIDKeyed are the commands whose `message_id` names the message the command
// itself puts on the wire. Those are the ones the contract remembers as
// `msg:<message_id>`, and the id being the caller's own is what makes the key hold
// across frames rather than only across redeliveries of one.
//
// `message.download_media` is deliberately absent even though its payload is required
// to carry a `message_id`: there the field names a message that already exists, so
// keying by it borrows the namespace of the send that created it, and a client asking
// for the media of a message it sent would be answered with that send's result.
var messageIDKeyed = map[CommandType]bool{
	CommandMessageSend:  true,
	CommandMessageEdit:  true,
	CommandMessageReact: true,
}

// NamesItsOwnMessage reports whether a `message_id` in this command's payload is the id
// of the message the command creates.
func (t CommandType) NamesItsOwnMessage() bool { return messageIDKeyed[t] }

// rpcCommands are the commands whose caller blocks on a reply. Everything else is
// fire and forget: the caller learns about failures through command.failed.
var rpcCommands = map[CommandType]bool{
	CommandSessionConnect:          true,
	CommandSessionStatus:           true,
	CommandSessionUpdate:           true,
	CommandAdminPing:               true,
	CommandMessageSend:             true,
	CommandMessageEdit:             true,
	CommandMessageRevoke:           true,
	CommandMessageReact:            true,
	CommandMessageDownloadMedia:    true,
	CommandHistoryRequest:          true,
	CommandContactCheck:            true,
	CommandContactProfilePicture:   true,
	CommandContactInfo:             true,
	CommandContactResolve:          true,
	CommandGroupCreate:             true,
	CommandGroupInfo:               true,
	CommandGroupList:               true,
	CommandGroupLeave:              true,
	CommandGroupParticipantsUpdate: true,
	CommandGroupNameSet:            true,
	CommandGroupDescriptionSet:     true,
	CommandGroupPhotoSet:           true,
	CommandGroupSettingsSet:        true,
	CommandGroupInviteGet:          true,
	CommandGroupJoinRequestsList:   true,
	CommandGroupJoinRequestsUpdate: true,
	// The caller waits for the call_id it will match call.answered and call.terminate by.
	CommandCallStart: true,
}

// IsRPC reports whether a command expects a reply on wa:reply:<command id>.
func IsRPC(t CommandType) bool { return rpcCommands[t] }

// Valid reports whether the type is part of this build's catalog.
func (t EventType) Valid() bool {
	for _, known := range AllEventTypes {
		if known == t {
			return true
		}
	}
	return false
}

// Valid reports whether the type is part of this build's catalog.
func (t CommandType) Valid() bool {
	for _, known := range AllCommandTypes {
		if known == t {
			return true
		}
	}
	return false
}
