package whatsmeow

import (
	"encoding/json"
	"strings"
	"testing"

	wm "go.mau.fi/whatsmeow"
	waE2E "go.mau.fi/whatsmeow/proto/waE2E"
	waEvents "go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"

	"github.com/fazer-ai/whatsapp-connector/internal/protocol"
)

const onceRef = `"ref":{"kind":"url","url":"http://rails:3000/blob"}`

// The envelope and the flag inside it are both what WhatsApp's own clients send, and the
// voice note's envelope is not the other two's. Read back through whatsmeow's unwrapping
// as well, which is what types the stanza: an envelope it does not open goes out as text.
func TestAViewOnceFileTravelsInItsEnvelope(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name, content string
		extension     bool
		leaf          func(*waE2E.Message) interface {
			GetViewOnce() bool
			GetContextInfo() *waE2E.ContextInfo
			GetDirectPath() string
		}
		caption func(*waE2E.Message) string
	}{
		{
			name:    "an image",
			content: `"kind":"image","mime":"image/jpeg","caption":"olha"`,
			leaf: func(m *waE2E.Message) interface {
				GetViewOnce() bool
				GetContextInfo() *waE2E.ContextInfo
				GetDirectPath() string
			} {
				return m.GetImageMessage()
			},
			caption: func(m *waE2E.Message) string { return m.GetImageMessage().GetCaption() },
		},
		{
			name:    "a video",
			content: `"kind":"video","mime":"video/mp4","caption":"olha"`,
			leaf: func(m *waE2E.Message) interface {
				GetViewOnce() bool
				GetContextInfo() *waE2E.ContextInfo
				GetDirectPath() string
			} {
				return m.GetVideoMessage()
			},
			caption: func(m *waE2E.Message) string { return m.GetVideoMessage().GetCaption() },
		},
		{
			name:      "a voice note",
			content:   `"kind":"audio","mime":"audio/ogg; codecs=opus","voice_note":true`,
			extension: true,
			leaf: func(m *waE2E.Message) interface {
				GetViewOnce() bool
				GetContextInfo() *waE2E.ContextInfo
				GetDirectPath() string
			} {
				return m.GetAudioMessage()
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			session, serving, uploads := outboundSession(t)
			serving.answer([]byte("bytes"), "")
			uploads.answer(&wm.UploadResponse{DirectPath: "/v/t62/x.enc", FileLength: 5}, nil)
			message := mustSendBody(t, session, `{"message_id":"3EB0","to":{"kind":"phone","id":"5511999990001"},
				"quoted":{"id":"3EB0ORIGINAL","from_me":true},"ephemeral":86400,
				"content":{"type":"media","view_once":true,`+tc.content+`,`+onceRef+`}}`)

			inside := message.GetViewOnceMessageV2().GetMessage()
			if tc.extension {
				inside = message.GetViewOnceMessageV2Extension().GetMessage()
			}
			if inside == nil {
				t.Fatalf("it did not go out in its envelope: %v", message)
			}
			// Nothing beside the envelope: the leaf next to it is a file that stays.
			alone := proto.CloneOf(message)
			alone.ViewOnceMessageV2, alone.ViewOnceMessageV2Extension = nil, nil
			if proto.Size(alone) != 0 {
				t.Fatalf("something travels beside the envelope: %v", alone)
			}

			leaf := tc.leaf(inside)
			if !leaf.GetViewOnce() {
				t.Fatal("the file inside the envelope does not carry the flag")
			}
			if leaf.GetDirectPath() != "/v/t62/x.enc" {
				t.Fatalf("the file inside points at %q", leaf.GetDirectPath())
			}
			if leaf.GetContextInfo().GetStanzaID() != "3EB0ORIGINAL" || leaf.GetContextInfo().GetExpiration() != 86400 {
				t.Fatalf("the quote or the chat's timer did not travel: %v", leaf.GetContextInfo())
			}
			if tc.caption != nil && tc.caption(inside) != "olha" {
				t.Fatalf("the caption is %q", tc.caption(inside))
			}

			if tc.extension && !inside.GetAudioMessage().GetPTT() {
				t.Fatal("a view-once voice note went out as an ordinary audio file inside the envelope")
			}

			event := (&waEvents.Message{RawMessage: message}).UnwrapRaw()
			if !viewOnce(event) || !event.IsViewOnceV2 || event.IsViewOnceV2Extension != tc.extension {
				t.Fatalf("whatsmeow reads it as view_once=%v v2=%v extension=%v",
					event.IsViewOnce, event.IsViewOnceV2, event.IsViewOnceV2Extension)
			}
			if tc.leaf(event.Message).GetDirectPath() == "" {
				t.Fatalf("whatsmeow does not find the file: %v", event.Message)
			}
		})
	}
}

// The flag left out and the flag left false are the ordinary file every client before it
// sent, with nothing on the wire that says otherwise.
func TestAFileWithoutViewOnceIsAnOrdinaryOne(t *testing.T) {
	t.Parallel()

	for name, flag := range map[string]string{"left out": ``, "false": `"view_once":false,`} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			session, serving, _ := outboundSession(t)
			serving.answer([]byte("bytes"), "")
			message := mustSendBody(t, session, `{"message_id":"3EB0","to":{"kind":"phone","id":"5511999990001"},
				"content":{"type":"media","kind":"image",`+flag+onceRef+`}}`)
			if message.GetImageMessage() == nil || message.GetImageMessage().ViewOnce != nil || isViewOnceEnvelope(message) {
				t.Fatalf("an ordinary image went out as %v", message)
			}
		})
	}
}

// Sent as the ordinary file it would otherwise be, each of these is a file that stays in
// front of somebody it was not meant to stay with, so none of them reaches the network.
func TestWhatCannotBeViewOnceIsRefusedBeforeItIsFetched(t *testing.T) {
	t.Parallel()

	const person = `{"kind":"phone","id":"5511999990001"}`
	for _, tc := range []struct {
		name, to, content string
		code              protocol.ErrorCode
	}{
		{"a document", person, `"kind":"document","mime":"application/pdf"`, protocol.ErrorInvalidPayload},
		{"a sticker", person, `"kind":"sticker","mime":"image/webp"`, protocol.ErrorInvalidPayload},
		{"an audio file", person, `"kind":"audio","mime":"audio/ogg; codecs=opus"`, protocol.ErrorInvalidPayload},
		{"a video note", person, `"kind":"video","mime":"video/mp4","video_note":true`, protocol.ErrorInvalidPayload},
		{"a voice note that is not opus", person, `"kind":"audio","mime":"audio/mpeg","voice_note":true`, protocol.ErrorInvalidPayload},
		{"a status", `{"kind":"status","id":"status"}`, `"kind":"image"`, protocol.ErrorUnsupported},
		{"a newsletter", `{"kind":"newsletter","id":"120363000000000000"}`, `"kind":"image"`, protocol.ErrorUnsupported},
		{"a broadcast list", `{"kind":"broadcast","id":"1755440000"}`, `"kind":"image"`, protocol.ErrorUnsupported},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			session, serving, uploads := outboundSession(t)
			wired := &wire{}
			session.handOver = wired.hand
			serving.answer([]byte("bytes"), "")
			_, err := session.send(t.Context(), &protocol.Command{
				Type: protocol.CommandMessageSend,
				Payload: json.RawMessage(`{"message_id":"3EB0","to":` + tc.to +
					`,"content":{"type":"media","view_once":true,` + tc.content + `,` + onceRef + `}}`),
			})
			assertCode(t, err, tc.code)
			if serving.count() != 0 || uploads.count() != 0 || wired.message != nil {
				t.Fatalf("a refused file was fetched %d and uploaded %d time(s), and sent as %v",
					serving.count(), uploads.count(), wired.message)
			}
		})
	}
}

// A voice note whose type nobody stated takes the one its address serves, which is after
// the payload was judged. An ordinary note that turns out to be an mp3 goes out as an
// audio file; this one has to stop there.
func TestAViewOnceVoiceNoteServedAsAnotherFormatIsNotSent(t *testing.T) {
	t.Parallel()

	session, serving, uploads := outboundSession(t)
	serving.answer([]byte("bytes"), "audio/mpeg")
	_, err := session.send(t.Context(), &protocol.Command{
		Type: protocol.CommandMessageSend,
		Payload: json.RawMessage(`{"message_id":"3EB0","to":{"kind":"phone","id":"5511999990001"},
			"content":{"type":"media","kind":"audio","voice_note":true,"view_once":true,` + onceRef + `}}`),
	})
	assertCode(t, err, protocol.ErrorInvalidPayload)
	if uploads.count() != 0 {
		t.Fatalf("a refused voice note was uploaded %d time(s)", uploads.count())
	}
}

// The preview is the picture at a lower resolution, and nothing makes the recipient's
// device forget it when the file is gone.
func TestAViewOnceFileGoesOutWithoutItsPreview(t *testing.T) {
	t.Parallel()

	const preview = `"thumbnail":"data:image/jpeg;base64,/9j/4AAQSkZJRg==",`
	for name, content := range map[string]string{
		"an image": `"kind":"image",`,
		"a video":  `"kind":"video",`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			session, serving, _ := outboundSession(t)
			serving.answer([]byte("bytes"), "")
			inside := mustSendBody(t, session, `{"message_id":"3EB0","to":{"kind":"phone","id":"5511999990001"},
				"content":{"type":"media","view_once":true,`+content+preview+onceRef+`}}`).GetViewOnceMessageV2().GetMessage()
			if len(inside.GetImageMessage().GetJPEGThumbnail())+len(inside.GetVideoMessage().GetJPEGThumbnail()) != 0 {
				t.Fatal("a view-once file went out with a preview that outlives it")
			}
		})
	}
}

// An edit carries the whole file again, so it is refused, and the row that says why holds
// nothing that opens the file.
func TestAViewOnceFileIsNotEditedAndItsKeyIsNotKept(t *testing.T) {
	t.Parallel()

	for name, content := range map[string]string{
		"an image with a caption": `"kind":"image","mime":"image/png","caption":"antes"`,
		"a voice note":            `"kind":"audio","mime":"audio/ogg; codecs=opus","voice_note":true`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			session, files, _ := outboundSession(t)
			wired := &wire{}
			session.handOver = wired.hand
			files.answer(tinyPNG(t), "")
			if _, err := session.send(t.Context(), &protocol.Command{Type: protocol.CommandMessageSend, Payload: json.RawMessage(
				`{"message_id":"3EB0ONCE",` + captionChat + `,"content":{"type":"media","view_once":true,` + content + `,` + onceRef + `}}`)}); err != nil {
				t.Fatalf("send: %v", err)
			}
			if !isViewOnceEnvelope(wired.message) {
				t.Fatalf("it went out as %v", wired.message)
			}

			kept, found, err := session.store.SentMedia(t.Context(), "3EB0ONCE")
			if err != nil || !found {
				t.Fatalf("the send left no record of itself: found=%v err=%v", found, err)
			}
			var body waE2E.Message
			if err := proto.Unmarshal(kept.Body, &body); err != nil {
				t.Fatalf("decode the record: %v", err)
			}
			if !isViewOnceEnvelope(&body) || body.GetViewOnceMessageV2().GetMessage() != nil {
				t.Fatalf("the record holds %v", &body)
			}

			wired.message = nil
			_, err = session.edit(t.Context(), &protocol.Command{Type: protocol.CommandMessageEdit, Payload: json.RawMessage(
				`{` + captionChat + `,"target_id":"3EB0ONCE","content":{"type":"text","body":"depois"}}`)})
			assertCode(t, err, protocol.ErrorUnsupported)
			// Not the refusal of a file with no caption, which this one may well have had.
			if !strings.Contains(err.Error(), "view once") {
				t.Fatalf("the refusal does not say why: %v", err)
			}
			if wired.message != nil {
				t.Fatalf("a refused edit reached the wire: %v", wired.message)
			}
		})
	}
}
