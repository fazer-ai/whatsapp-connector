package whatsmeow

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	wm "go.mau.fi/whatsmeow"

	waE2E "go.mau.fi/whatsmeow/proto/waE2E"
	waTypes "go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"

	"github.com/fazer-ai/whatsapp-connector/internal/protocol"
)

// The three commands that act on a message that already exists.
//
// None of them is a verb of its own on the wire: WhatsApp carries an edit, a revoke and
// a reaction as ordinary messages whose body says what they do to another one. So all
// three end where a send ends, and what differs is the body they build, the key they
// build it around, and the answer the contract's table says they give back.
//
// What they have in common is that key. Every one of them names a message somebody
// already has, and naming it wrongly is the failure that matters: WhatsApp accepts a key
// that resolves to nothing, the send reports success, and the recipient sees no edit, no
// deletion and no reaction. There is no acknowledgement that says otherwise, so what
// cannot be built correctly is refused here instead.

// editRequest, revokeRequest and reactRequest are three shapes rather than one wide one.
//
// The contract gives each command its own payload, and they overlap only in naming a
// chat and a target. Decoded through a single struct, a field one of them adds later
// under a name another already reads differently would change what the other means --
// which is the compatibility the contract's additive rule exists to keep.
type editRequest struct {
	MessageID string           `json:"message_id"`
	To        protocol.Address `json:"to"`
	TargetID  string           `json:"target_id"`
	Content   json.RawMessage  `json:"content"`
}

type revokeRequest struct {
	To          protocol.Address  `json:"to"`
	TargetID    string            `json:"target_id"`
	Participant *protocol.Address `json:"participant"`
}

type reactRequest struct {
	MessageID    string           `json:"message_id"`
	To           protocol.Address `json:"to"`
	TargetID     string           `json:"target_id"`
	TargetFromMe bool             `json:"target_from_me"`
	// A pointer, because the two ways this can be missing mean opposite things: an empty
	// string is how the contract says "take the reaction off", and no field at all is a
	// caller that did not say what to react with. Decoded into a string both arrive as
	// "" and every malformed command would silently remove a reaction instead.
	Emoji             *string           `json:"emoji"`
	TargetParticipant *protocol.Address `json:"target_participant"`
}

// edit carries out `message.edit`.
func (s *Session) edit(ctx context.Context, command *protocol.Command) (json.RawMessage, error) {
	var req editRequest
	if err := json.Unmarshal(command.Payload, &req); err != nil {
		return nil, protocol.NewError(protocol.ErrorInvalidPayload,
			"an edit has to say which message it corrects, in which chat, and to what")
	}
	if req.TargetID == "" {
		return nil, protocol.NewError(protocol.ErrorInvalidPayload,
			"an edit has to name the message it corrects")
	}
	to, err := jidOf(req.To)
	if err != nil {
		return nil, err
	}
	text, err := editedText(req.Content)
	if err != nil {
		return nil, err
	}
	if err := s.readyToSend(); err != nil {
		return nil, err
	}
	corrected, to, err := s.correction(ctx, to, req.TargetID, text)
	if err != nil {
		return nil, err
	}

	client := s.current()
	// The key BuildEdit puts together is `from_me: true` and nothing else, which is the
	// whole of what WhatsApp allows: a message is edited by whoever sent it. The
	// contract carries no way to say otherwise for exactly that reason.
	sent, err := s.putOnTheWire(ctx, to, s.orDerived(command, req.MessageID),
		client.BuildEdit(to, req.TargetID, corrected))
	if err != nil {
		return nil, err
	}
	return json.Marshal(map[string]any{
		"message_id": sent.ID,
		"timestamp":  sent.Timestamp.UnixMilli(),
		"client_ref": nil,
	})
}

// correction is the message an edit puts on the wire, and the chat it goes to.
//
// A text correction of a media message this account sent is a new caption, and it goes
// out as the whole media message again: measured on a real account, WhatsApp ignores a
// text correction of a file, and the recipient keeps the original caption while the edit
// is reported as done (#32). It
// goes to the chat the file was sent to, whatever the edit named: the id names the
// message, which lives in that one chat, and the client may name it by the number or the
// LID of one person, which this account cannot always tell apart once it has restarted.
// Sent anywhere else the file's keys would reach a chat that never had them.
//
// A message that is not kept goes out as the text it was asked to be, to the chat named.
// When it was a file after all, WhatsApp leaves it as it was.
func (s *Session) correction(
	ctx context.Context, to waTypes.JID, targetID, text string,
) (*waE2E.Message, waTypes.JID, error) {
	reading, read := context.WithTimeout(ctx, s.storeLimit)
	kept, found, err := s.store.SentMedia(reading, targetID)
	read()
	if err != nil {
		// Not knowing whether the target is a file is not a reason to guess that it is
		// text: sent as text onto a media message, the correction is acknowledged and
		// WhatsApp quietly leaves the caption as it was.
		return nil, waTypes.EmptyJID, fmt.Errorf("read whether %s is a media message this account sent: %w", targetID, err)
	}
	if !found {
		// No context alongside it. The contract's edit payload carries no quote and no
		// mentions, so there is nothing to put in one, and a correction that invented an
		// empty context would drop the quote the original was sent with.
		corrected, err := textToSend(&textContent{Body: text}, nil)
		return corrected, to, err
	}
	chat, err := waTypes.ParseJID(kept.Chat)
	if err != nil {
		return nil, waTypes.EmptyJID, fmt.Errorf("read the chat %s was sent to: %w", targetID, err)
	}
	// An empty caption is one removed, which a text message has no equivalent of.
	corrected, err := recaptioned(kept.Body, text)
	return corrected, chat, err
}

// recaptioned is a media message as it was sent, with its caption replaced.
//
// The file's coordinates, its preview and whatever it quoted go out again as they were,
// so the recipient's copy of the file keeps resolving and nothing is uploaded again.
func recaptioned(body []byte, caption string) (*waE2E.Message, error) {
	var message waE2E.Message
	if err := proto.Unmarshal(body, &message); err != nil {
		return nil, fmt.Errorf("decode a kept media message: %w", err)
	}
	switch {
	case isViewOnceEnvelope(&message):
		// The correction would be the whole file again, to somebody who may have opened it
		// already, and WhatsApp's own clients offer no edit of one.
		return nil, protocol.NewError(protocol.ErrorUnsupported,
			"the message this edit names was sent as view once, and those are not edited")
	case message.GetImageMessage() != nil:
		message.ImageMessage.Caption = proto.String(caption)
	case message.GetVideoMessage() != nil:
		message.VideoMessage.Caption = proto.String(caption)
	case message.GetDocumentWithCaptionMessage().GetMessage().GetDocumentMessage() != nil:
		message.DocumentWithCaptionMessage.Message.DocumentMessage.Caption = proto.String(caption)
	case message.GetDocumentMessage() != nil:
		// Sent without a caption, so it went out bare, and with one it travels in the
		// envelope a send would have put it in: see renderMedia.
		if caption == "" {
			break
		}
		document := message.DocumentMessage
		document.Caption = proto.String(caption)
		return &waE2E.Message{DocumentWithCaptionMessage: &waE2E.FutureProofMessage{
			Message: &waE2E.Message{DocumentMessage: document},
		}}, nil
	default:
		// A voice note, a video note, an audio file or a sticker: WhatsApp gives them no
		// caption (a video note's leaf has the field, and the circle never shows it), so
		// there is nothing to correct, and a text correction would be acknowledged and
		// change nothing.
		return nil, protocol.NewError(protocol.ErrorUnsupported,
			"the message this edit names is a file that carries no caption")
	}
	return &message, nil
}

// revoke carries out `message.revoke`.
func (s *Session) revoke(ctx context.Context, command *protocol.Command) (json.RawMessage, error) {
	var req revokeRequest
	if err := json.Unmarshal(command.Payload, &req); err != nil {
		return nil, protocol.NewError(protocol.ErrorInvalidPayload,
			"a revoke has to say which message it deletes and in which chat")
	}
	if req.TargetID == "" {
		return nil, protocol.NewError(protocol.ErrorInvalidPayload,
			"a revoke has to name the message it deletes")
	}
	if req.To.Kind == protocol.AddressNewsletter {
		// Measured on a real channel: the stanza whatsmeow builds for this --
		// `edit=admin_revoke`, no body, the stanza id rewritten to the post's -- is
		// answered without an error, the post stays in the channel, and nothing is
		// published to the followers or to the owner. The only side that believes the
		// post is gone is the client that asked, which is worse than a refusal: a refusal
		// sends somebody to delete it from the phone.
		//
		// A channel names a post by its `server_id`, the way a reaction does, and the
		// contract carries no field it could arrive in. whatsmeow has no primitive for
		// this either -- `NewsletterSendReaction` and `NewsletterMarkViewed` take a server
		// id, and there is no deletion beside them -- so there is nothing to call even
		// once the id is in hand. Refused until #134 has both.
		//
		// An edit is not in the same position and is not refused: whatsmeow rewrites the
		// stanza id to the target's there too, and the correction lands, which was
		// measured in the same session.
		return nil, protocol.NewError(protocol.ErrorUnsupported,
			"this connector cannot delete a channel post yet")
	}
	to, err := jidOf(req.To)
	if err != nil {
		return nil, err
	}
	// Absent is the ordinary case and means the account's own message. Present is a
	// group admin deleting somebody else's, and it is passed on as it stands even in a
	// chat where WhatsApp will not act on it: the contract puts no condition on the
	// field, and a connector that added one would refuse a payload a client is entitled
	// to send.
	sender, err := jidOfMaybe(req.Participant)
	if err != nil {
		return nil, err
	}
	if err := s.readyToSend(); err != nil {
		return nil, err
	}
	// The same question a reaction's participant answers, for the same reason: an admin
	// deleting somebody's message in a group names them in the key.
	if sender, err = s.asTheGroupAddresses(ctx, to, sender); err != nil {
		return nil, err
	}

	client := s.current()
	// Derived like the other two, even though a revoke's payload has no id field of its
	// own to leave out. The window is the same one: the record that answers a redelivery
	// is written after the send, so a crash between them sends this again, and a fresh
	// stanza id is a second revoke the receiving client has no way to recognise as the
	// first. What it does with one whose target is already gone is its business, and
	// not something to find out per outage.
	//
	if _, err := s.putOnTheWire(ctx, to, s.orDerived(command, ""),
		client.BuildRevoke(to, sender, req.TargetID)); err != nil {
		return nil, err
	}
	// `null`, which is what the contract's table says a revoke answers. There is no id
	// worth handing back: the message this puts on the wire exists to make another one
	// disappear, and nothing ever refers to it again.
	return json.Marshal(nil)
}

// react carries out `message.react`.
func (s *Session) react(ctx context.Context, command *protocol.Command) (json.RawMessage, error) {
	var req reactRequest
	if err := json.Unmarshal(command.Payload, &req); err != nil {
		return nil, protocol.NewError(protocol.ErrorInvalidPayload,
			"a reaction has to say which message it is on, in which chat, and with what")
	}
	if req.TargetID == "" {
		return nil, protocol.NewError(protocol.ErrorInvalidPayload,
			"a reaction has to name the message it is on")
	}
	if req.Emoji == nil {
		return nil, protocol.NewError(protocol.ErrorInvalidPayload,
			"a reaction has to say what to react with, and an empty one takes it off")
	}
	if req.To.Kind == protocol.AddressStatus {
		// A reaction to somebody's status is a message to that person on WhatsApp, and
		// this is not the path that sends one. `status@broadcast` is where an account
		// publishes its own status, so SendMessage asks whatsmeow for the account's
		// status audience and encrypts the stanza to every contact in it: the author
		// gets it only if they happen to be in that list, and everybody else in it gets
		// an envelope about a status they may never have seen. Refused until #36 sends
		// it where it belongs.
		//
		// A revoke is not refused with it: deleting one's own status is exactly a
		// message to that audience, so the fan-out there is the point rather than the
		// bug.
		return nil, protocol.NewError(protocol.ErrorUnsupported,
			"this connector cannot react to a status yet")
	}
	if req.To.Kind == protocol.AddressNewsletter {
		// A channel takes a reaction through a node of its own, keyed by the post's
		// `server_id` rather than by a message key -- whatsmeow has NewsletterSendReaction
		// for it, and the contract carries no field the server id could arrive in. Sent
		// the ordinary way it goes out as a message naming a key the channel cannot
		// resolve, and the send reports success. Refused until #34 does it properly.
		//
		// An edit is not in the same position and is not refused: whatsmeow rewrites the
		// stanza id to the target's, which is how a channel names what is being changed,
		// and the correction lands. A deletion is refused beside this one, for the same
		// reason and separately measured -- #134.
		return nil, protocol.NewError(protocol.ErrorUnsupported,
			"this connector cannot react to a channel post yet")
	}
	to, err := jidOf(req.To)
	if err != nil {
		return nil, err
	}
	sender, err := whoSentTheTarget(&req, to)
	if err != nil {
		return nil, err
	}
	if err := s.readyToSend(); err != nil {
		return nil, err
	}
	if sender, err = s.asTheGroupAddresses(ctx, to, sender); err != nil {
		return nil, err
	}

	client := s.current()
	sent, err := s.putOnTheWire(ctx, to, s.orDerived(command, req.MessageID),
		client.BuildReaction(to, sender, req.TargetID, *req.Emoji))
	if err != nil {
		return nil, err
	}
	return json.Marshal(map[string]any{
		"message_id": sent.ID,
		"timestamp":  sent.Timestamp.UnixMilli(),
		"client_ref": nil,
	})
}

// whoSentTheTarget is the JID a reaction's key is built around, and getting it wrong is
// the silent failure this whole file is written against: WhatsApp accepts a reaction
// whose key resolves to no message, answers with a timestamp, and nobody ever sees it.
//
// An empty JID is how whatsmeow's BuildMessageKey is told the target is the account's
// own, so that is what a caller saying `target_from_me` gets back.
func whoSentTheTarget(req *reactRequest, chat waTypes.JID) (waTypes.JID, error) {
	if req.TargetFromMe {
		if req.TargetParticipant != nil {
			// Both, and they cannot both be true. Guessing which one the caller meant
			// puts the reaction on somebody else's message or on none at all, and the
			// send says it worked either way.
			return waTypes.EmptyJID, protocol.NewError(protocol.ErrorInvalidPayload,
				"a reaction cannot be on the account's own message and on somebody else's at once")
		}
		return waTypes.EmptyJID, nil
	}
	if req.TargetParticipant != nil {
		return jidOf(*req.TargetParticipant)
	}
	switch chat.Server {
	case waTypes.DefaultUserServer, waTypes.HiddenUserServer:
		// A chat with one other person: whoever it is with is who sent everything in it
		// that the account did not, so the chat names the sender on its own.
		return chat, nil
	default:
		// Anywhere else there are many, and the key needs the one. Refused rather than
		// sent with the chat in the sender's place: that builds a key naming a message
		// the group itself sent, which is no message, and the reaction lands nowhere.
		return waTypes.EmptyJID, protocol.NewError(protocol.ErrorInvalidPayload,
			fmt.Sprintf("a reaction on somebody else's message in a %s has to say whose", req.To.Kind))
	}
}

// asTheGroupAddresses rewrites a participant into the addressing its group uses.
//
// A group is addressed by phone number or by LID, and a message key in it names its
// sender in whichever of the two the group is on. The client does not know which: this
// connector publishes a sender as both, and the one a client hands back is whichever it
// files contacts under -- Chatwoot answers with the LID whenever it has one. Passed
// through into a key for a group still on phone numbers, that names a participant no
// message in it was ever sent by, and WhatsApp accepts the key, answers with a timestamp
// and shows nothing. whatsmeow does not rewrite it either: it picks the addressing for
// the stanza and leaves the key in the body as it was built.
//
// Costs a round trip for the group's metadata, and only on a group whose key names a
// participant -- a direct chat's does not, which is where this is not called at all.
//
// The two failures are answered differently, which is the point of splitting them. Not
// being able to read the group leaves the participant as the caller gave it: that is what
// this did before, no worse, and refusing a reaction because a metadata query had a bad
// second would break one that mostly works. Reading the group and then having nothing to
// translate with is the other half: the namespace is known to be wrong and there is
// nothing to build a right one from, so it is refused rather than sent to be ignored.
func (s *Session) asTheGroupAddresses(
	ctx context.Context, chat, participant waTypes.JID,
) (waTypes.JID, error) {
	if participant.IsEmpty() || chat.Server != waTypes.GroupServer {
		return participant, nil
	}
	placed, remembered, err := s.placeInTheGroup(ctx, chat, participant)
	var unnamed noSuchNaming
	switch {
	case errors.As(err, &unreadableGroup{}):
		// Nothing was learned about the group, so nothing is claimed about the
		// participant: it goes as it came, which is what this did before the translation
		// existed and is no worse. Refusing a reaction because a metadata query had a bad
		// second would break one that mostly works.
		return participant, nil
	case !errors.As(err, &unnamed):
		return placed, err
	}
	// The group was read and its addressing has no name for this participant. Whether
	// that is the answer depends on where the reading came from.
	//
	// A reading that came off the wire has nothing fresher behind it, so asking again
	// would spend a second round trip to be told the same thing.
	if !remembered {
		return waTypes.EmptyJID, unnamed.refusal()
	}
	// A remembered one goes stale in exactly one direction, phone numbers to LIDs, and
	// this is what that costs: the group has moved, the participant is known by LID alone
	// -- a privacy setting is enough, and `addressing.go` says why the number is the half
	// that goes missing -- and translating a correct LID into a phone that does not exist
	// refuses a reaction that would have worked. So the refusal is what pays for a
	// re-read, and only the refusal: one round trip on a path that was about to fail
	// outright, against one per action if the entry were dropped on a timer.
	s.forgetGroupMode(chat)
	placed, _, err = s.placeInTheGroup(ctx, chat, participant)
	var unread unreadableGroup
	switch {
	case errors.As(err, &unread):
		// The re-read did not happen, so nothing confirmed or denied the reading behind
		// the refusal -- and that reading is the one this re-read exists to doubt.
		//
		// Answered as the re-read failing, never as the stale refusal. `invalid_payload`
		// tells a client its address is wrong and a client that hears it stops sending
		// that address; not knowing is not that. Every way a read can fail is somebody
		// else's to act on -- wait out a rate limit, reconnect, look at the logs -- and
		// none of them is the payload's fault.
		//
		// Sending the participant as it came is equally out. A key naming a member the
		// group has no name for is accepted by WhatsApp, answered with a timestamp and
		// shown to nobody, and a client can act on an error and cannot see a no-op.
		return waTypes.EmptyJID, contactFailure(unread.cause, "reading of the group")
	case !errors.As(err, &unnamed):
		return placed, err
	}
	// Read as freshly as it can be and still no name for this participant. Now it is the
	// address, and the client is told so.
	return waTypes.EmptyJID, unnamed.refusal()
}

// unreadableGroup is `placeInTheGroup` saying the group itself could not be read, so it
// learned nothing and is claiming nothing. What the caller does with that depends on
// whether anything else is known about the participant.
type unreadableGroup struct{ cause error }

func (e unreadableGroup) Error() string {
	return fmt.Sprintf("the group's addressing could not be read: %v", e.cause)
}

func (e unreadableGroup) Unwrap() error { return e.cause }

// noSuchNaming is `placeInTheGroup` telling its caller that this reading of the group
// needed the participant translated and the translation did not arrive. Both ways that
// happens are the same thing to the caller, and the reason they are one sentinel is that
// a fresher reading can make either go away without the store's answer changing at all:
// a group that has moved to LIDs does not need the participant translated, so the lookup
// that failed is not performed.
//
// The timeout is deliberately not in here. That is the caller's own budget running out,
// and spending what is left of it on a second reading is how a deadline turns into two.
type noSuchNaming struct {
	wanted      protocol.AddressKind
	participant waTypes.JID
	// cause is the store's failure, or nil when the store answered and had nothing.
	// They are one sentinel on the way up and two different answers at the end of it.
	cause error
}

func (e noSuchNaming) Error() string {
	if e.cause != nil {
		return fmt.Sprintf("looking up how %s is addressed in the group: %v", e.participant, e.cause)
	}
	return fmt.Sprintf("the group names its senders by %s and there is no %s for %s",
		e.wanted, e.wanted, e.participant)
}

func (e noSuchNaming) Unwrap() error { return e.cause }

// refusal is what a client is told once the group has been read as freshly as it can be
// and the translation still did not arrive.
//
// The store having a bad second is not the caller's payload and must not be answered as
// one: told its address is wrong, a client stops sending it. What went wrong was logged
// and is not sent -- a reply crosses into a client's UI, and a driver's own words there
// are noise to whoever reads them and a description of this deployment's insides to
// whoever does not, the same reason the fetch answers out of a closed vocabulary rather
// than repeating net/http.
//
// The other arm names the participant the way the caller named it, which is also the only
// way an address is allowed to cross: a JID in here would put `@s.whatsapp.net` in a
// client's UI and its own server names in this connector's replies.
func (e noSuchNaming) refusal() error {
	if e.cause != nil {
		return protocol.NewError(protocol.ErrorInternal,
			"could not look up how that participant is addressed in the group")
	}
	named, _ := addressOf(e.participant)
	return protocol.NewError(protocol.ErrorInvalidPayload,
		fmt.Sprintf("that group names its senders by %s, and this session has no %s for the %s %s",
			e.wanted, e.wanted, named.Kind, named.ID))
}

// placeInTheGroup is asTheGroupAddresses over one reading of the group.
func (s *Session) placeInTheGroup(
	ctx context.Context, chat, participant waTypes.JID,
) (placed waTypes.JID, remembered bool, err error) {
	read := s.groupMode
	if read == nil {
		read = s.groupModeCached
	}
	info, remembered, err := read(ctx, chat)
	if err != nil {
		s.log.Warn().Err(err).Str("chat", chat.String()).
			Msg("could not read the group's addressing")
		return participant, remembered, unreadableGroup{cause: err}
	}
	// Kept as the contract's own kind rather than the server behind it, because it ends
	// up in a message that crosses the wire, where an address is `{kind, id}` and never a
	// raw JID.
	wanted, wantedServer := protocol.AddressPhone, waTypes.DefaultUserServer
	if info == waTypes.AddressingModeLID {
		wanted, wantedServer = protocol.AddressLID, waTypes.HiddenUserServer
	}
	if participant.Server == wantedServer {
		return participant, remembered, nil
	}
	alt, err := s.current().Store.GetAltJID(ctx, participant)
	switch {
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		// The caller's own budget, and it has run out. Reported as anything else the
		// send reads as this connector breaking.
		return waTypes.EmptyJID, remembered, protocol.NewError(protocol.ErrorTimeout,
			"the mapping this group's addressing needs did not arrive before the command's deadline")
	case err != nil:
		// The store having a bad second, which the next attempt may well not have -- and
		// which a fresher reading of the group can skip past entirely, if the group has
		// moved to the namespace the participant is already in.
		s.log.Warn().Err(err).Str("chat", chat.String()).Str("participant", participant.String()).
			Msg("could not look up how a participant is addressed in a group")
		return waTypes.EmptyJID, remembered,
			noSuchNaming{wanted: wanted, participant: participant, cause: err}
	case alt.IsEmpty():
		// Asked and answered against this reading of the group: there is no mapping, so
		// there is no key naming this participant that the group would resolve.
		//
		// Whether that is final depends on how fresh the reading was, which is the
		// caller's to know and not this function's, so it comes back as the sentinel and
		// the caller decides between asking again and refusing.
		return waTypes.EmptyJID, remembered, noSuchNaming{wanted: wanted, participant: participant}
	}
	return alt, remembered, nil
}

// groupModeCached asks how a group addresses its members, and asks WhatsApp only the
// first time it is asked about a group.
//
// The cost this saves is one metadata round trip per reaction, per admin revoke and per
// group read mark, for as long as the session is up. What it costs instead is one per
// group, on the first of those.
//
// Nothing drops an entry on a timer. A notification about the group drops its entry
// (`handle`, #125), which bounds a stale reading by the group's next change rather than by
// the next reconnection, and costs one round trip on the next action after a change.
// Past that, nothing needs to. The migration only runs one way, phone numbers to LIDs, so
// a stale entry says phone about a group that has moved, and that has exactly two
// outcomes. A member with both spellings is named by phone in a
// LID group, which `TestLiveGroupKeyNamespace` measured as harmless. A member known by
// LID alone -- a privacy setting is enough, and `addressing.go` says why the number is
// the half that goes missing -- has no phone to be named by, and translating into one
// that does not exist would refuse a reaction that was correct as it came.
//
// That second outcome is the other thing that invalidates an entry: `asTheGroupAddresses`
// forgets the group and asks again rather than refusing, so the round trip is paid on the
// path that was about to fail. The inverse staleness, which is the one this whole
// translation exists for, a cache cannot produce: it would need a group to move from LIDs
// back to phone numbers.
//
// whatsmeow keeps the same value in a cache of its own and accepts the same staleness for
// the send itself -- `sendGroup` picks the stanza's addressing out of it, and asks once
// per group too. That cache is not read here: it is reachable only through
// `DangerousInternals`, whose name is its contract, and its reader answers a miss it
// cannot file with a nil and no error. This one is ours, and invalidating it later is a
// line in this file rather than an upstream question.
// forgetGroupMode drops what was remembered about one group, so the next read asks
// WhatsApp again.
func (s *Session) forgetGroupMode(chat waTypes.JID) {
	s.mu.Lock()
	delete(s.groupModes, chat)
	s.mu.Unlock()
}

func (s *Session) groupModeCached(
	ctx context.Context, chat waTypes.JID,
) (waTypes.AddressingMode, bool, error) {
	s.mu.Lock()
	mode, known := s.groupModes[chat]
	s.mu.Unlock()
	if known {
		return mode, true, nil
	}

	// Read before the query, compared after it. A reconnection empties this map so the
	// first group action on the new socket goes back to WhatsApp, and an answer that was
	// already in flight when that happened would otherwise be written in afterwards --
	// putting a reading of the old connection back exactly where the emptying had just
	// taken it from, and taking whatsmeow's stale member list with it.
	on, _ := s.connection()

	info, err := s.current().GetGroupInfo(ctx, chat)
	if err != nil {
		return "", false, err
	}

	s.rememberGroupMode(chat, info.AddressingMode, on)
	// Answered either way. The reading is what this connection was told and is the best
	// there is for the command in hand; only keeping it is conditional.
	return info.AddressingMode, false, nil
}

// rememberGroupMode files a reading of a group, unless the connection it was read on is
// no longer the one the session is on.
//
// Its own function so the discarding half can be reached from a test. Everything above it
// needs a socket, and the race it exists for -- an answer still in flight when a
// reconnection empties the map -- cannot be arranged against one.
func (s *Session) rememberGroupMode(chat waTypes.JID, mode waTypes.AddressingMode, on int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.transitions.Load() != on {
		return
	}
	if s.groupModes == nil {
		s.groupModes = map[waTypes.JID]waTypes.AddressingMode{}
	}
	s.groupModes[chat] = mode
}

// jidOfMaybe is jidOf for a field the contract makes optional, where absent and an
// explicit null mean the same thing and neither is an error.
func jidOfMaybe(address *protocol.Address) (waTypes.JID, error) {
	if address == nil {
		return waTypes.EmptyJID, nil
	}
	return jidOf(*address)
}

// orDerived is the id to put a message on the wire under.
//
// The contract requires one on a send and makes it optional on an edit and a reaction,
// so this fills in what a caller left out. Derived rather than generated, because the id
// is what carries invariant 5 the last mile: a stanza id is what the receiving client
// deduplicates on, so a command whose reply was lost has to arrive under the same one or
// it lands a second edit and a second reaction. The window is narrow and real -- the
// session layer answers a redelivery from its record, and the record is written after
// the send, so a crash between the two is a command that runs twice.
//
// Seeded with what the session layer keys that record on, so the two agree on which
// commands are the same one: the caller's `idempotency_key` where there is one, and the
// command's own id otherwise. The session id and the command type go in as well, so two
// sessions handed the same key do not send each other's stanza id.
func (s *Session) orDerived(command *protocol.Command, messageID string) string {
	if messageID != "" {
		return messageID
	}
	seed := command.IdempotencyKey
	if seed == "" {
		seed = command.ID
	}
	if seed == "" {
		// Nothing identifies this command, so nothing can make it idempotent. A derived
		// id would be the same for every command of this type on this session, and the
		// receiving client would discard all but the first as duplicates -- which is
		// worse than the repeat this exists to stop.
		return s.current().GenerateMessageID()
	}
	sum := sha256.Sum256([]byte(s.sid + "\x00" + string(command.Type) + "\x00" + seed))
	// The shape whatsmeow generates, so nothing downstream can tell one of these from
	// one of its own.
	return wm.WebMessageIDPrefix + strings.ToUpper(hex.EncodeToString(sum[:9]))
}

// editedText is the text a message is being corrected to.
//
// Text only: the contract carries a correction as text, and a caption is corrected by
// naming a media message this account sent, which is the edit's to find out (#32).
func editedText(raw json.RawMessage) (string, error) {
	var body struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(raw, &body); err != nil || body.Type == "" {
		return "", protocol.NewError(protocol.ErrorInvalidPayload,
			"an edit has to say what the message is being corrected to")
	}
	if body.Type != "text" {
		return "", protocol.NewError(protocol.ErrorUnsupported,
			fmt.Sprintf("this connector cannot correct a message to %q yet", body.Type))
	}
	// A body the payload leaves out, or sends as null, is a malformed edit and not an empty
	// one: on a file an empty correction removes the caption, which nothing should do by
	// omission.
	var present struct {
		Body *string `json:"body"`
	}
	if err := json.Unmarshal(raw, &present); err != nil || present.Body == nil {
		return "", protocol.NewError(protocol.ErrorInvalidPayload, "an edit to text has to carry the text")
	}
	content, err := decodeBody[textContent](raw, body.Type)
	if err != nil {
		return "", err
	}
	return content.Body, nil
}
