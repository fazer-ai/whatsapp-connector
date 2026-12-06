package whatsmeow

import (
	"encoding/json"
	"testing"

	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	waTypes "go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"

	"github.com/fazer-ai/whatsapp-connector/internal/media"
	"github.com/fazer-ai/whatsapp-connector/internal/protocol"
)

// tiedTo is the association WhatsApp puts on an album item or an HD copy.
func tiedTo(kind waE2E.MessageAssociation_AssociationType, parent *string) *waE2E.MessageContextInfo {
	tie := &waE2E.MessageAssociation{AssociationType: kind.Enum()}
	if parent != nil {
		tie.ParentMessageKey = &waCommon.MessageKey{ID: parent}
	}
	return &waE2E.MessageContextInfo{MessageAssociation: tie}
}

func associatedImage(context *waE2E.MessageContextInfo) *waE2E.Message {
	return &waE2E.Message{
		ImageMessage: &waE2E.ImageMessage{
			Mimetype:   proto.String("image/jpeg"),
			DirectPath: proto.String(directPath), MediaKey: []byte("key"), FileEncSHA256: encSHA256(),
		},
		MessageContextInfo: context,
	}
}

func associatedVideo(context *waE2E.MessageContextInfo) *waE2E.Message {
	return &waE2E.Message{
		VideoMessage: &waE2E.VideoMessage{
			Mimetype:   proto.String("video/mp4"),
			DirectPath: proto.String(directPath), MediaKey: []byte("key"), FileEncSHA256: encSHA256(),
		},
		MessageContextInfo: context,
	}
}

// wrapped is how WhatsApp sends an album item or an HD copy: the media inside
// `associatedChildMessage`, which whatsmeow does not open (#438).
func wrapped(inner *waE2E.Message, outer *waE2E.MessageContextInfo) *waE2E.Message {
	return &waE2E.Message{
		AssociatedChildMessage: &waE2E.FutureProofMessage{Message: inner},
		MessageContextInfo:     outer,
	}
}

func TestAnAlbumItemOrAnHDCopyIsPublishedAsTheMediaItCarries(t *testing.T) {
	t.Parallel()

	parent := proto.String("3EB0PARENT")
	for _, tc := range []struct {
		name    string
		message *waE2E.Message
		kind    protocol.MediaKind
		want    *protocol.Association
	}{
		{"an album photo", wrapped(associatedImage(tiedTo(waE2E.MessageAssociation_MEDIA_ALBUM, parent)), nil),
			protocol.MediaImage, &protocol.Association{Kind: protocol.AssociationAlbumItem, ParentID: "3EB0PARENT"}},
		{"an album video", wrapped(associatedVideo(tiedTo(waE2E.MessageAssociation_MEDIA_ALBUM, parent)), nil),
			protocol.MediaVideo, &protocol.Association{Kind: protocol.AssociationAlbumItem, ParentID: "3EB0PARENT"}},
		{"an HD photo", wrapped(associatedImage(tiedTo(waE2E.MessageAssociation_HD_IMAGE_DUAL_UPLOAD, parent)), nil),
			protocol.MediaImage, &protocol.Association{Kind: protocol.AssociationHDCopy, ParentID: "3EB0PARENT"}},
		{"an HD video", wrapped(associatedVideo(tiedTo(waE2E.MessageAssociation_HD_VIDEO_DUAL_UPLOAD, parent)), nil),
			protocol.MediaVideo, &protocol.Association{Kind: protocol.AssociationHDCopy, ParentID: "3EB0PARENT"}},
		{"an HEVC video", wrapped(associatedVideo(tiedTo(waE2E.MessageAssociation_HEVC_VIDEO_DUAL_UPLOAD, parent)), nil),
			protocol.MediaVideo, nil},
		{"a streamed HD video", wrapped(associatedVideo(tiedTo(waE2E.MessageAssociation_STREAMED_HD_VIDEO_DUAL_UPLOAD, parent)), nil),
			protocol.MediaVideo, &protocol.Association{Kind: protocol.AssociationHDCopy, ParentID: "3EB0PARENT"}},
		{"an original photo", wrapped(associatedImage(tiedTo(waE2E.MessageAssociation_ORIGINAL_IMAGE_DUAL_UPLOAD, parent)), nil),
			protocol.MediaImage, &protocol.Association{Kind: protocol.AssociationHDCopy, ParentID: "3EB0PARENT"}},
		{"an original video", wrapped(associatedVideo(tiedTo(waE2E.MessageAssociation_ORIGINAL_VIDEO_DUAL_UPLOAD, parent)), nil),
			protocol.MediaVideo, &protocol.Association{Kind: protocol.AssociationHDCopy, ParentID: "3EB0PARENT"}},
		{"an album photo tied on the wrapper", wrapped(associatedImage(nil), tiedTo(waE2E.MessageAssociation_MEDIA_ALBUM, parent)),
			protocol.MediaImage, &protocol.Association{Kind: protocol.AssociationAlbumItem, ParentID: "3EB0PARENT"}},
		{"an HD video tied on the wrapper", wrapped(associatedVideo(nil), tiedTo(waE2E.MessageAssociation_HD_VIDEO_DUAL_UPLOAD, parent)),
			protocol.MediaVideo, &protocol.Association{Kind: protocol.AssociationHDCopy, ParentID: "3EB0PARENT"}},
		{"a kind the contract does not name", wrapped(associatedImage(tiedTo(waE2E.MessageAssociation_MOTION_PHOTO, parent)), nil),
			protocol.MediaImage, nil},
		{"an album photo with no parent", wrapped(associatedImage(tiedTo(waE2E.MessageAssociation_MEDIA_ALBUM, nil)), nil),
			protocol.MediaImage, nil},
		{"an album photo whose parent has no id", wrapped(associatedImage(tiedTo(waE2E.MessageAssociation_MEDIA_ALBUM, proto.String(""))), nil),
			protocol.MediaImage, nil},
		{"a photo sent alone", associatedImage(nil), protocol.MediaImage, nil},
		{"an album photo with nothing to open", associatedImage(tiedTo(waE2E.MessageAssociation_MEDIA_ALBUM, parent)),
			protocol.MediaImage, &protocol.Association{Kind: protocol.AssociationAlbumItem, ParentID: "3EB0PARENT"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			session, downloads := mediaSession(t, media.Options{})
			downloads.answer([]byte("os bytes"), nil)

			emissions, acknowledged := deliver(t, session, mediaEvent("3EB0CHILD", tc.message), 1)
			if !acknowledged {
				t.Fatal("the message was left unacknowledged")
			}
			if emissions[0].Type != protocol.EventMessageReceived {
				t.Fatalf("the session published %s, want the message", emissions[0].Type)
			}
			content := mediaContentOf(t, emissions[0])
			if content.Kind != tc.kind || content.Ref == nil {
				t.Fatalf("published %+v, want the %s with the file that was stored", content, tc.kind)
			}

			var payload struct {
				Message struct {
					ID          string                `json:"id"`
					Association *protocol.Association `json:"association"`
				} `json:"message"`
			}
			if err := json.Unmarshal(emissions[0].Payload, &payload); err != nil {
				t.Fatalf("decode the event: %v", err)
			}
			if payload.Message.ID != "3EB0CHILD" {
				t.Fatalf("published under %q, want the wrapped message's own id", payload.Message.ID)
			}
			got := payload.Message.Association
			if (got == nil) != (tc.want == nil) || (got != nil && *got != *tc.want) {
				t.Fatalf("the association is %+v, want %+v", got, tc.want)
			}
			if tc.want == nil {
				var fields struct {
					Message map[string]json.RawMessage `json:"message"`
				}
				if err := json.Unmarshal(emissions[0].Payload, &fields); err != nil {
					t.Fatalf("decode the event: %v", err)
				}
				if _, present := fields.Message["association"]; present {
					t.Fatal("a message with no association to publish carries the field anyway")
				}
			}
			validateAgainstContract(t, "event_message_received", emissions[0].Payload)
		})
	}
}

// What rides inside the wrapper is the message's own: its caption, the message it quotes
// and who it mentions are on the media part, and opening the wrapper is what reaches them.
func TestAnAlbumItemKeepsTheCaptionTheQuoteAndTheMentionsItCarries(t *testing.T) {
	t.Parallel()

	session, downloads := mediaSession(t, media.Options{})
	downloads.answer([]byte("os bytes"), nil)

	inner := associatedImage(tiedTo(waE2E.MessageAssociation_MEDIA_ALBUM, proto.String("3EB0ALBUM")))
	inner.ImageMessage.Caption = proto.String("Foto da equipe")
	inner.ImageMessage.ContextInfo = &waE2E.ContextInfo{
		StanzaID:     proto.String("3EB0QUOTED"),
		MentionedJID: []string{"5511999990001@" + waTypes.DefaultUserServer},
	}

	emissions, _ := deliver(t, session, mediaEvent("3EB0CHILD", wrapped(inner, nil)), 1)
	content := mediaContentOf(t, emissions[0])
	if content.Caption != "Foto da equipe" {
		t.Fatalf("the caption is %q, want the one inside the wrapper", content.Caption)
	}
	var payload struct {
		Message protocol.InboundMessage `json:"message"`
	}
	if err := json.Unmarshal(emissions[0].Payload, &payload); err != nil {
		t.Fatalf("decode the event: %v", err)
	}
	if payload.Message.QuotedID != "3EB0QUOTED" {
		t.Fatalf("the quote is %q, want the message the item answers", payload.Message.QuotedID)
	}
	want := protocol.Address{Kind: protocol.AddressPhone, ID: "5511999990001"}
	if len(payload.Message.Mentions) != 1 || payload.Message.Mentions[0] != want {
		t.Fatalf("the mentions are %+v, want %+v", payload.Message.Mentions, want)
	}
}

// A tie on something that is not a photo or a video is no association to publish: there is
// no file to put on the parent, and a client told otherwise would merge a text into it.
func TestATieOnATextIsNotPublished(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	message := &waE2E.Message{
		Conversation:       proto.String("oi"),
		MessageContextInfo: tiedTo(waE2E.MessageAssociation_HD_IMAGE_DUAL_UPLOAD, proto.String("3EB0PARENT")),
	}
	emission := publishedBy(t, session, mediaEvent("3EB0CHILD", message))
	var fields struct {
		Message map[string]json.RawMessage `json:"message"`
	}
	if err := json.Unmarshal(emission.Payload, &fields); err != nil {
		t.Fatalf("decode the event: %v", err)
	}
	if tie, present := fields.Message["association"]; present {
		t.Fatalf("a text carries association %s", tie)
	}
}
