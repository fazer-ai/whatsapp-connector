package whatsmeow

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	"image/color"
	"image/jpeg"
	"image/png"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/rs/zerolog"
	wm "go.mau.fi/whatsmeow"
	waE2E "go.mau.fi/whatsmeow/proto/waE2E"
	"google.golang.org/protobuf/proto"

	"github.com/fazer-ai/whatsapp-connector/internal/protocol"
)

func TestFirstLinkIsTheLinkAsWritten(t *testing.T) {
	t.Parallel()

	for text, want := range map[string]string{
		"":                                         "",
		"no link here, fazer.ai included":          "",
		"veja https://youtu.be/abc":                "https://youtu.be/abc",
		"veja: HTTPS://Example.com/A?b=c#d ok":     "HTTPS://Example.com/A?b=c#d",
		"fim de frase https://a.com/x.":            "https://a.com/x",
		"(https://a.com/x)":                        "https://a.com/x",
		"https://a.com/wiki/Go_(lang)":             "https://a.com/wiki/Go_(lang)",
		"*https://a.com/x*":                        "https://a.com/x",
		"https://a.com/x\nhttps://b.com":           "https://a.com/x",
		"https://user:pass@localhost https://b.co": "https://b.co",
		"https://":                                 "",
		"veja https://x.com/maria_":                "https://x.com/maria_",
		"_https://x.com/maria_":                    "https://x.com/maria",
		"*_https://a.com/x_*":                      "https://a.com/x",
		"*Acesse https://a.com/x*":                 "https://a.com/x",
		"_oi_ https://x.com/maria_":                "https://x.com/maria_",
		"maria_silva https://x.com/maria_":         "https://x.com/maria_",
		"*oi\nhttps://a.com/x*":                    "https://a.com/x*",
		"“https://a.com/x”":                        "https://a.com/x",
		"https://a.com/x…":                         "https://a.com/x",
		"https://a.com/x\u00a0agora":               "https://a.com/x",
		"xhttps://a.com":                           "",
		"ftp://a.com/x":                            "",
		"<https://a.com/x>":                        "https://a.com/x",
	} {
		if got := firstLink(text); got != want {
			t.Errorf("firstLink(%q) = %q, want %q", text, got, want)
		}
	}
}

func TestReadHeadPrefersWhatIsWrittenForACard(t *testing.T) {
	t.Parallel()

	base, _ := url.Parse("https://site.example/blog/post")
	for name, tc := range map[string]struct {
		page, title, description, picture string
	}{
		"open graph": {
			`<html><head><title>plain</title><meta property="og:title" content="A &amp; B">` +
				`<meta property="og:description" content="what it is"><meta property="og:image" content="/p.png"></head>`,
			"A & B", "what it is", "https://site.example/p.png",
		},
		"twitter": {
			`<head><meta name="twitter:title" content="T"><meta name="twitter:image" content="https://cdn.example/i.jpg">`,
			"T", "", "https://cdn.example/i.jpg",
		},
		"plain": {
			`<head><title> Only a title </title><meta name="description" content="D"></head>`,
			"Only a title", "D", "",
		},
		"nothing after the head is read": {
			`<head></head><body><title>not this</title><meta property="og:title" content="nor this">`, "", "", "",
		},
		"a head cut short": {`<head><meta property="og:title" content="T"><meta prop`, "T", "", ""},
	} {
		page := readHead(strings.NewReader(tc.page), base)
		if page.title != tc.title || page.description != tc.description {
			t.Errorf("%s: read %q and %q, want %q and %q", name, page.title, page.description, tc.title, tc.description)
		}
		if got := strings.Join(page.pictures, " "); got != tc.picture {
			t.Errorf("%s: picture %q, want %q", name, got, tc.picture)
		}
	}
}

func TestPublicAddressIsOnlyTheInternet(t *testing.T) {
	t.Parallel()

	for address, want := range map[string]bool{
		"142.250.79.46":           true,
		"2800:3f0:4001:80e::200e": true,
		"127.0.0.1":               false,
		"10.1.2.3":                false,
		"172.16.0.1":              false,
		"192.168.1.1":             false,
		"169.254.169.254":         false,
		"100.100.100.200":         false,
		"0.0.0.0":                 false,
		"198.18.0.1":              false,
		"224.0.0.1":               false,
		"255.255.255.255":         false,
		"::1":                     false,
		"::":                      false,
		"::ffff:10.0.0.1":         false,
		"::ffff:127.0.0.1":        false,
		"64:ff9b::a00:1":          false,
		"2002:a00:1::":            false,
		"2001:0:1::":              false,
		"fd00:ec2::254":           false,
		"fe80::1":                 false,
	} {
		if got := publicAddress(netip.MustParseAddr(address)); got != want {
			t.Errorf("publicAddress(%s) = %v, want %v", address, got, want)
		}
	}
}

// The real transport, against a server on this machine: a link to the deployment's own
// network is refused at the dial, before anything is asked of it.
func TestALinkToAPrivateAddressIsNeverFetched(t *testing.T) {
	t.Parallel()

	asked := false
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { asked = true }))
	defer server.Close()

	_, err := newLinkCards().describe(t.Context(), server.URL)
	if !errors.Is(err, errPrivateAddress) {
		t.Fatalf("describe: %v, want errPrivateAddress", err)
	}
	if asked {
		t.Fatal("the private address was asked for its page")
	}
}

func TestALinkIsNotFollowedOutOfHTTP(t *testing.T) {
	t.Parallel()

	file, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, "file:///etc/passwd", http.NoBody)
	if err := followingALink(file, nil); !errors.Is(err, errNotOverHTTP) {
		t.Errorf("a redirect to a file: %v", err)
	}
	next, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://b.example/", http.NoBody)
	next.Header.Set("Referer", "https://a.example/?token=x")
	if err := followingALink(next, nil); err != nil || next.Header.Get("Referer") != "" {
		t.Errorf("a redirect: %v, referer %q", err, next.Header.Get("Referer"))
	}
	if err := followingALink(next, make([]*http.Request, fetchRedirects+1)); !errors.Is(err, errTooManyRedirects) {
		t.Errorf("a loop: %v", err)
	}
}

func TestYoutubeVideo(t *testing.T) {
	t.Parallel()

	for link, want := range map[string]bool{
		"https://youtu.be/P7Dy1vdCVhw":                true,
		"https://www.youtube.com/watch?v=P7Dy1vdCVhw": true,
		"https://youtube.com/shorts/abc":              true,
		"https://www.youtube.com/@fazer-ai":           false,
		"https://youtu.be/":                           false,
		"https://notyoutube.com/watch?v=x":            false,
	} {
		address, _ := url.Parse(link)
		if got := youtubeVideo(address); got != want {
			t.Errorf("youtubeVideo(%s) = %v, want %v", link, got, want)
		}
	}
}

func TestCardTextIsOneValidLine(t *testing.T) {
	t.Parallel()

	if got := cardText(" a\n\t b\xff ", 10); got != "a b" {
		t.Errorf("cardText = %q", got)
	}
	if got := cardText(strings.Repeat("ç", 20), 10); utf8.RuneCountInString(got) != 10 || !utf8.ValidString(got) {
		t.Errorf("cardText kept %q", got)
	}
}

// pictureOf is a PNG of this size.
func pictureOf(t *testing.T, width, height int) []byte {
	t.Helper()
	drawn := image.NewRGBA(image.Rect(0, 0, width, height))
	drawn.Set(0, 0, color.White)
	var out bytes.Buffer
	if err := png.Encode(&out, drawn); err != nil {
		t.Fatalf("encode a picture: %v", err)
	}
	return out.Bytes()
}

// site is a web site for the card to be read from, and a session that reads it.
func site(t *testing.T, pages map[string]http.HandlerFunc) (*Session, *wire, *uploads, string) {
	t.Helper()
	session, _, sent := outboundSession(t)
	wired := &wire{}
	session.handOver = wired.hand
	mux := http.NewServeMux()
	for path, page := range pages {
		mux.HandleFunc(path, page)
	}
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	session.linkCards = &linkCards{
		client: &http.Client{CheckRedirect: followingALink, Transport: &http.Transport{DisableKeepAlives: true}},
		oembed: server.URL + "/oembed", drawing: make(chan struct{}, 1),
	}
	session.linkCardWait = 5 * time.Second
	return session, wired, sent, server.URL
}

func htmlPage(body string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = fmt.Fprint(w, body)
	}
}

func served(mimetype string, body []byte) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", mimetype)
		_, _ = w.Write(body)
	}
}

func sendText(ctx context.Context, t *testing.T, session *Session, kind, body string) {
	t.Helper()
	payload, err := json.Marshal(map[string]any{
		"message_id": "3EB0", "to": map[string]string{"kind": kind, "id": "5511999990002"},
		"content": map[string]string{"type": "text", "body": body},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := session.send(ctx, &protocol.Command{Type: protocol.CommandMessageSend, Payload: payload}); err != nil {
		t.Fatalf("send: %v", err)
	}
}

func TestATextWithALinkGoesOutWithItsCard(t *testing.T) {
	t.Parallel()

	session, wired, sent, at := site(t, map[string]http.HandlerFunc{
		"/post": htmlPage(`<head><meta property="og:title" content="Título"><meta property="og:description" content="Sobre">` +
			`<meta property="og:image" content="/p.png"></head>`),
		"/p.png": served("image/png", pictureOf(t, 2400, 1200)),
	})
	sent.answer(&wm.UploadResponse{
		DirectPath: "/v/thumb", MediaKey: []byte("key"), FileSHA256: []byte("sha"), FileEncSHA256: []byte("enc"),
	}, nil)

	body := "Veja: " + at + "/post."
	sendText(t.Context(), t, session, "phone", body)

	card := wired.message.GetExtendedTextMessage()
	if card.GetText() != body || card.GetMatchedText() != at+"/post" {
		t.Fatalf("text %q, matched %q", card.GetText(), card.GetMatchedText())
	}
	if wired.message.Conversation != nil {
		t.Error("the text went out twice, once without its card")
	}
	if card.GetTitle() != "Título" || card.GetDescription() != "Sobre" {
		t.Errorf("title %q, description %q", card.GetTitle(), card.GetDescription())
	}
	inline, err := jpeg.DecodeConfig(bytes.NewReader(card.GetJPEGThumbnail()))
	if err != nil || inline.Width != inlineSide || inline.Height != inlineSide/2 {
		t.Errorf("inline thumbnail %dx%d: %v", inline.Width, inline.Height, err)
	}
	if card.GetThumbnailDirectPath() != "/v/thumb" || string(card.GetMediaKey()) != "key" ||
		string(card.GetThumbnailSHA256()) != "sha" || string(card.GetThumbnailEncSHA256()) != "enc" ||
		card.GetMediaKeyTimestamp() == 0 {
		t.Errorf("the uploaded picture is not on the card: %v", card)
	}
	if card.GetThumbnailWidth() != uploadedSide || card.GetThumbnailHeight() != uploadedSide/2 {
		t.Errorf("uploaded picture %dx%d", card.GetThumbnailWidth(), card.GetThumbnailHeight())
	}
}

// A quote, a mention or a timer travels on the same message the card does.
func TestACardKeepsWhatRidesAlongside(t *testing.T) {
	t.Parallel()

	session, _, _, at := site(t, map[string]http.HandlerFunc{"/": htmlPage("<title>T</title>")})
	message := session.withLinkCard(t.Context(), peerJID(t), &waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{
		Text: proto.String(at), ContextInfo: &waE2E.ContextInfo{StanzaID: proto.String("quoted")},
	}})
	card := message.GetExtendedTextMessage()
	if card.GetTitle() != "T" || card.GetContextInfo().GetStanzaID() != "quoted" {
		t.Fatalf("card %v", card)
	}
}

func TestAVideoIsAskedAboutAndItsFullPictureIsPreferred(t *testing.T) {
	t.Parallel()

	for name, full := range map[string]bool{"with the full picture": true, "without it": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var asked, at string
			pages := map[string]http.HandlerFunc{
				"/oembed": func(w http.ResponseWriter, r *http.Request) {
					asked = r.URL.Query().Get("url")
					w.Header().Set("Content-Type", "application/json")
					_, _ = fmt.Fprintf(w, `{"title":"Vídeo","author_name":"Canal","thumbnail_url":"%s/hqdefault.jpg"}`, at)
				},
				"/hqdefault.jpg": served("image/png", pictureOf(t, 480, 360)),
			}
			want := uint32(480)
			if full {
				pages["/maxresdefault.jpg"] = served("image/png", pictureOf(t, 1280, 720))
				want = uploadedSide
			}
			session, wired, sent, address := site(t, pages)
			at = address
			sent.answer(&wm.UploadResponse{DirectPath: "/v/thumb"}, nil)

			sendText(t.Context(), t, session, "phone", "https://youtu.be/P7Dy1vdCVhw")
			card := wired.message.GetExtendedTextMessage()
			if asked != "https://youtu.be/P7Dy1vdCVhw" || card.GetTitle() != "Vídeo" || card.GetDescription() != "Canal" {
				t.Fatalf("asked about %q, card %v", asked, card)
			}
			if card.GetThumbnailWidth() != want {
				t.Errorf("picture %d wide, want %d", card.GetThumbnailWidth(), want)
			}
		})
	}
}

// Whatever goes wrong with the page, the text goes out as it was asked to.
func TestATextGoesOutWithoutACardThatCannotBeMade(t *testing.T) {
	t.Parallel()

	session, wired, _, at := site(t, map[string]http.HandlerFunc{
		"/untitled": htmlPage("<head></head>"),
		"/file":     served("application/zip", []byte("PK")),
		"/broken":   func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusInternalServerError) },
		"/silent":   func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() },
	})
	session.linkCardWait = 200 * time.Millisecond
	for _, path := range []string{"/untitled", "/file", "/broken", "/silent", "/absent"} {
		clear(session.linkCards.kept)
		sendText(t.Context(), t, session, "phone", at+path)
		if wired.message.GetConversation() != at+path || wired.message.ExtendedTextMessage != nil {
			t.Errorf("%s: sent %v", path, wired.message)
		}
	}
}

func TestACardSurvivesItsPicture(t *testing.T) {
	t.Parallel()

	titled := func(picture string) http.HandlerFunc {
		return htmlPage(`<title>T</title><meta property="og:image" content="` + picture + `">`)
	}
	session, wired, sent, at := site(t, map[string]http.HandlerFunc{
		"/gone": titled("/404.png"), "/notone": titled("/text.png"), "/small": titled("/small.png"), "/large": titled("/large.png"),
		"/text.png":  served("image/png", []byte("not a picture")),
		"/small.png": served("image/png", pictureOf(t, 100, 100)),
		"/large.png": served("image/png", pictureOf(t, 800, 400)),
	})
	// An upload WhatsApp refuses: only the large picture gets as far as one.
	sent.answer(nil, errors.New("refused"))
	for path, inline := range map[string]bool{"/gone": false, "/notone": false, "/small": true, "/large": true} {
		sendText(t.Context(), t, session, "phone", at+path)
		card := wired.message.GetExtendedTextMessage()
		if card.GetTitle() != "T" || (len(card.GetJPEGThumbnail()) > 0) != inline || card.ThumbnailDirectPath != nil {
			t.Errorf("%s: card %v", path, card)
		}
	}
}

// The header alone says how many pixels a file unfolds into, and it is asked first.
func TestAPictureTooLargeToDecodeIsLeftOut(t *testing.T) {
	t.Parallel()

	huge := pictureOf(t, 1, 1)
	// The IHDR's width and height, which DecodeConfig reads under the chunk's checksum.
	bomb := append([]byte{}, huge...)
	copy(bomb[16:24], []byte{0, 0, 0xff, 0xff, 0, 0, 0xff, 0xff})
	session, _, _, at := site(t, map[string]http.HandlerFunc{"/p.png": served("image/png", bomb)})
	if picture := session.linkCards.picture(t.Context(), []string{at + "/p.png"}); picture != nil {
		t.Fatal("a picture past the limit was decoded")
	}
}

func TestACardTakesAtMostHalfTheDeadline(t *testing.T) {
	t.Parallel()

	if got := linkCardWait(t.Context(), time.Second); got != time.Second {
		t.Errorf("with no deadline, %s", got)
	}
	short, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if got := linkCardWait(short, time.Minute); got > 500*time.Millisecond {
		t.Errorf("with a second left, %s", got)
	}
}

func TestACardIsOnlyForAChat(t *testing.T) {
	t.Parallel()

	asked := 0
	session, wired, _, at := site(t, map[string]http.HandlerFunc{"/": func(w http.ResponseWriter, r *http.Request) {
		asked++
		htmlPage("<title>T</title>")(w, r)
	}})
	sendText(t.Context(), t, session, "newsletter", at)
	if asked != 0 || wired.message.GetConversation() != at {
		t.Errorf("a channel's post: asked %d times, sent %v", asked, wired.message)
	}
	sendText(t.Context(), t, session, "group", at)
	if asked != 1 || wired.message.GetExtendedTextMessage().GetTitle() != "T" {
		t.Errorf("a group's message: asked %d times, sent %v", asked, wired.message)
	}
	session.linkCards = nil
	sendText(t.Context(), t, session, "phone", at)
	if asked != 1 || wired.message.GetConversation() != at {
		t.Errorf("with cards off: asked %d times, sent %v", asked, wired.message)
	}
}

func TestACorrectedTextCarriesTheCardOfItsLink(t *testing.T) {
	t.Parallel()

	session, wired, _, at := site(t, map[string]http.HandlerFunc{"/": htmlPage("<title>T</title>")})
	payload := fmt.Sprintf(`{"to":{"kind":"phone","id":"5511999990002"},"target_id":"3EB0AA",`+
		`"content":{"type":"text","body":%q}}`, at)
	if _, err := session.edit(t.Context(), &protocol.Command{ID: "c1", Type: protocol.CommandMessageEdit, Payload: json.RawMessage(payload)}); err != nil {
		t.Fatalf("edit: %v", err)
	}
	edited := wired.message.GetEditedMessage().GetMessage().GetProtocolMessage().GetEditedMessage()
	if edited.GetExtendedTextMessage().GetTitle() != "T" {
		t.Fatalf("edited to %v", edited)
	}
}

func TestSessionsMakeCardsWhenTheInstanceDoes(t *testing.T) {
	t.Parallel()

	for _, on := range []bool{true, false} {
		waEngine := mustEngine(t, openStore(t), Options{LinkCards: on}, zerolog.Nop())
		opened, err := waEngine.Open(t.Context(), "sid")
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		if got := opened.(*Session).linkCards != nil; got != on { //nolint:forcetypeassert // the engine's own type
			t.Errorf("with LinkCards %v a session makes cards: %v", on, got)
		}
		if err := waEngine.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}
}

func TestAPictureWaitsItsTurnOnlyAsLongAsItsCard(t *testing.T) {
	t.Parallel()

	cards := newLinkCards()
	cards.drawing <- struct{}{}
	short, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if _, err := cards.drawn(short, pictureOf(t, 10, 10)); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("with the turn taken: %v", err)
	}
	<-cards.drawing
	for range 2 {
		if _, err := cards.drawn(t.Context(), pictureOf(t, 10, 10)); err != nil {
			t.Fatalf("with the turn free: %v", err)
		}
	}
}

// A campaign sends one link to many people, and the sends behind each other have their
// deadlines running: the page is waited for once, whether it answers or not.
func TestAPageIsAskedOncePerWhile(t *testing.T) {
	t.Parallel()

	var good, silent atomic.Int32
	session, wired, _, at := site(t, map[string]http.HandlerFunc{
		"/good": func(w http.ResponseWriter, r *http.Request) {
			good.Add(1)
			htmlPage("<title>T</title>")(w, r)
		},
		"/silent/": func(_ http.ResponseWriter, r *http.Request) {
			silent.Add(1)
			<-r.Context().Done()
		},
	})
	for range 3 {
		sendText(t.Context(), t, session, "phone", at+"/good")
		if wired.message.GetExtendedTextMessage().GetTitle() != "T" {
			t.Fatalf("sent %v", wired.message)
		}
	}
	session.linkCardWait = 100 * time.Millisecond
	for _, page := range []string{"/silent/a", "/silent/b"} {
		sendText(t.Context(), t, session, "phone", at+page)
	}
	if good.Load() != 1 || silent.Load() != 1 {
		t.Errorf("asked the good page %d times and the silent site %d, want once each", good.Load(), silent.Load())
	}
}

func TestKeptCardsAreBoundedAndForgotten(t *testing.T) {
	t.Parallel()

	cards := newLinkCards()
	cards.keep("first", keptCard{err: errNoCard}, time.Minute)
	for i := range maxKeptCards {
		cards.keep(strconv.Itoa(i), keptCard{err: errNoCard}, time.Hour)
	}
	if _, ok := cards.recall("first"); ok || len(cards.kept) != maxKeptCards {
		t.Errorf("kept %d cards, the first among them: %v", len(cards.kept), ok)
	}
	cards.keep("0", keptCard{err: errNoCard}, -time.Second)
	if _, ok := cards.recall("0"); ok {
		t.Error("an answer past its time was used")
	}
}
