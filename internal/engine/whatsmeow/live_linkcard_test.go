//go:build live

// The card under a link, between two real accounts. What only WhatsApp answers is whether
// its servers take the picture as a link's thumbnail and hand it back to the recipient;
// whether the phone draws the card is for a person to look at, on the counterpart's phone.
//
//	go test -tags live -timeout 5m -v ./internal/engine/whatsmeow/ -run TestLiveLinkCard
//
// WAC_LIVE_LINK names another page than the default one.
package whatsmeow

import (
	"bytes"
	"cmp"
	"image/jpeg"
	"os"
	"testing"
	"time"

	waE2E "go.mau.fi/whatsmeow/proto/waE2E"
	waEvents "go.mau.fi/whatsmeow/types/events"
)

func TestLiveLinkCard(t *testing.T) {
	subject, counterpart, container := liveBoth(t, MediaOptions{})
	liveMustBePaired(t, container, liveSID)
	to := liveMustBePaired(t, container, liveCounterpartSID)
	subject.linkCards = newLinkCards()

	liveResume(t, subject)
	liveResume(t, counterpart)

	link := cmp.Or(os.Getenv("WAC_LIVE_LINK"), "https://youtu.be/P7Dy1vdCVhw")
	id := subject.current().GenerateMessageID()
	arrived := make(chan *waE2E.ExtendedTextMessage, 1)
	handler := counterpart.current().AddEventHandler(func(event any) {
		if message, ok := event.(*waEvents.Message); ok && message.Info.ID == id {
			arrived <- message.Message.GetExtendedTextMessage()
		}
	})
	defer counterpart.current().RemoveEventHandler(handler)

	started := time.Now()
	liveSayUnder(t, subject, to.User, "Cartão de link: "+link, id)
	t.Logf("sent in %s", time.Since(started))

	var card *waE2E.ExtendedTextMessage
	select {
	case card = <-arrived:
	case <-time.After(time.Minute):
		t.Fatal("the message did not arrive")
	}
	if card.GetMatchedText() != link || card.GetTitle() == "" || len(card.GetJPEGThumbnail()) == 0 {
		t.Fatalf("matched %q, title %q, thumbnail of %d bytes", card.GetMatchedText(), card.GetTitle(), len(card.GetJPEGThumbnail()))
	}
	picture, err := counterpart.current().DownloadThumbnail(t.Context(), card)
	if err != nil {
		t.Fatalf("the recipient could not fetch the card's picture: %v", err)
	}
	size, err := jpeg.DecodeConfig(bytes.NewReader(picture))
	if err != nil {
		t.Fatalf("the card's picture is not one: %v", err)
	}
	t.Logf("%q arrived with a picture of %dx%d, %d bytes", card.GetTitle(), size.Width, size.Height, len(picture))
}
