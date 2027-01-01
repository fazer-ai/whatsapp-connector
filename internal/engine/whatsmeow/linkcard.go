package whatsmeow

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	_ "image/gif" // the formats a page's picture comes in
	"image/jpeg"
	_ "image/png" // the same
	"io"
	"mime"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode"

	wm "go.mau.fi/whatsmeow"
	waE2E "go.mau.fi/whatsmeow/proto/waE2E"
	waTypes "go.mau.fi/whatsmeow/types"
	"golang.org/x/image/draw"
	_ "golang.org/x/image/webp" // the same
	"golang.org/x/net/html"
	"golang.org/x/net/html/charset"
	"google.golang.org/protobuf/proto"
)

// The card under a text that carries a link: the page's title, its description and its
// picture. WhatsApp does not build one on the way through, and neither does the
// recipient's client: whoever sends the message sends the card in it, so a connector that
// sends the text alone delivers a bare link.
//
// A card is decoration on a message that stands without it. Nothing here fails a send:
// a page that does not answer, answers with something else or has no title leaves the text
// going out exactly as it would have.

const (
	// linkCardBudget is the most a send waits for its card, the page, the picture and the
	// picture's upload together. The session sends one message at a time, so this is also
	// what a link to a dead site costs the messages behind it.
	linkCardBudget = 4 * time.Second
	// A page is asked about once for as long as its answer is kept, which is what makes a
	// campaign that sends one link to many people wait for it once: a send that waits holds
	// up the ones behind it, whose deadlines are already running. One that failed is asked
	// again sooner.
	cardKept     = 5 * time.Minute
	failureKept  = time.Minute
	maxKeptCards = 32
	// maxPageBytes is how much of a page is read looking for its head.
	maxPageBytes = 2 << 20
	// maxPictureBytes and maxPicturePixels bound the picture: the first what is
	// downloaded, the second what decoding it allocates, which a small file can make
	// arbitrarily large. The second is a little over a 4K frame.
	maxPictureBytes  = 5 << 20
	maxPicturePixels = 9_000_000
	// inlineSide is the longest side of the thumbnail inside the message, which is drawn
	// while the uploaded one is fetched. uploadedSide is the longest side of that one, and
	// largeCardWidth the width from which a picture is worth a large card at all.
	inlineSide     = 192
	uploadedSide   = 1200
	largeCardWidth = 300
	// What a card shows of a title and a description is a line or two. Longer than this is
	// a page putting its text in its head, carried by every copy of the message.
	maxCardTitle       = 300
	maxCardDescription = 600
	// linkCardAgent is what a page is asked as. Sites serve the card's metadata to the
	// clients known to draw one, and a login wall to anything they do not recognise.
	linkCardAgent = "WhatsApp/2"
)

// youtubeOEmbed answers a video's title and picture. The video's own page does not, asked
// from a data centre: YouTube serves it a consent or bot-check page instead.
const youtubeOEmbed = "https://www.youtube.com/oembed"

// errNoCard is a page there is no card to be made from.
var errNoCard = errors.New("whatsmeow: that page describes nothing to draw a card from")

// errPrivateAddress is a page somewhere other than the public internet.
var errPrivateAddress = errors.New("whatsmeow: a link's page is only fetched from a public address")

// linkPage is what a page says about itself.
type linkPage struct {
	title       string
	description string
	// pictures are the addresses its picture may be at, the best one first.
	pictures []string
}

// withLinkCard is a text message with the card for its first link, or the message as it
// came when it has no link, when it is not a text, or when no card could be made in time.
func (s *Session) withLinkCard(ctx context.Context, to waTypes.JID, message *waE2E.Message) *waE2E.Message {
	if s.linkCards == nil || !takesLinkCard(to) {
		return message
	}
	text := message.GetExtendedTextMessage()
	if text == nil {
		if message.Conversation == nil {
			return message
		}
		text = &waE2E.ExtendedTextMessage{Text: message.Conversation}
	}
	link := firstLink(text.GetText())
	if link == "" {
		return message
	}

	building, cancel := context.WithTimeout(ctx, linkCardWait(ctx, s.linkCardWait))
	defer cancel()
	card, err := s.linkCards.of(building, link)
	if err != nil {
		// Neither the link nor the library's own wording, which repeats it: a link is part
		// of what somebody wrote.
		s.log.Debug().Str("reason", whyNoCard(err)).Msg("a link goes out without its card")
		return message
	}

	text.MatchedText = proto.String(link)
	text.Title = proto.String(card.title)
	if card.description != "" {
		text.Description = proto.String(card.description)
	}
	if card.picture != nil {
		s.drawCard(building, text, card.picture)
	}
	return &waE2E.Message{ExtendedTextMessage: text}
}

// takesLinkCard is the chats a card is made for. A channel takes its pictures through an
// upload of its own, which this connector does not do for a file either.
func takesLinkCard(to waTypes.JID) bool {
	switch to.Server {
	case waTypes.DefaultUserServer, waTypes.HiddenUserServer, waTypes.GroupServer:
		return true
	default:
		return false
	}
}

// linkCardWait is how long this card may take: the budget, or half of what the caller's
// deadline leaves when that is shorter. The other half is the message's own, which is
// the thing the caller is waiting for.
func linkCardWait(ctx context.Context, budget time.Duration) time.Duration {
	if deadline, ok := ctx.Deadline(); ok {
		return min(budget, time.Until(deadline)/2)
	}
	return budget
}

// drawCard puts the picture on the card: a thumbnail inside the message, and the larger
// one uploaded beside it when there is one. One that does not upload leaves the card with
// the thumbnail it already has.
func (s *Session) drawCard(ctx context.Context, text *waE2E.ExtendedTextMessage, picture *cardPicture) {
	text.JPEGThumbnail = picture.inline
	if picture.large == nil {
		return
	}
	uploaded, err := s.upload(ctx, wm.MediaLinkThumbnail, bytes.NewReader(picture.large))
	if err != nil {
		s.log.Debug().Err(err).Msg("a link's card goes out with its small picture only")
		return
	}
	text.ThumbnailDirectPath = proto.String(uploaded.DirectPath)
	text.ThumbnailSHA256 = uploaded.FileSHA256
	text.ThumbnailEncSHA256 = uploaded.FileEncSHA256
	text.MediaKey = uploaded.MediaKey
	text.MediaKeyTimestamp = proto.Int64(time.Now().Unix())
	text.ThumbnailWidth = proto.Uint32(uint32(picture.size.X))  //nolint:gosec // at most uploadedSide
	text.ThumbnailHeight = proto.Uint32(uint32(picture.size.Y)) //nolint:gosec // at most uploadedSide
}

// whyNoCard is the reason in words of this connector's own.
func whyNoCard(err error) string {
	switch {
	case errors.Is(err, errNoCard):
		return "the page describes nothing"
	case errors.Is(err, errPrivateAddress):
		return "the page is not on a public address"
	case errors.Is(err, context.DeadlineExceeded):
		return "the page did not answer in time"
	default:
		return whyUnreachable(err)
	}
}

// linkPattern is a link written out with its scheme. A bare domain is left alone: read as
// a link, every abbreviation with a dot in it would be looked up. It ends at any space or
// quotation mark, not only the ASCII ones.
var linkPattern = regexp.MustCompile(`(?i)(?:^|[^a-z0-9])(https?://[^\s\p{Z}\p{Cf}<>"“”„‘’«»…]+)`)

// firstLink is the first link in a text, exactly as it is written there, or "".
//
// Exactly, because the recipient's client finds the link the card belongs to by looking
// for this string in the text.
func firstLink(text string) string {
	for _, found := range linkPattern.FindAllStringSubmatchIndex(text, -1) {
		link := withoutTrailingPunctuation(text[found[2]:found[3]], text[:found[2]])
		// A link with credentials in it is not shown to the site it names by this side.
		if parsed, err := url.Parse(link); err == nil && parsed.Hostname() != "" && parsed.User == nil {
			return link
		}
	}
	return ""
}

// withoutTrailingPunctuation drops what belongs to the sentence and not to the link: the
// full stop after it, a closing bracket that was opened before it, and a formatting mark
// still open when the link starts. One that was not is the link's own: a profile's name may end in `_`, and
// without it the address is somebody else's.
func withoutTrailingPunctuation(link, before string) string {
	line := before[strings.LastIndexByte(before, '\n')+1:]
	for link != "" {
		last := link[len(link)-1]
		switch last {
		case '.', ',', ';', ':', '!', '?', '\'':
		case '*', '_', '~', '`':
			if !leftOpen(line, rune(last)) {
				return link
			}
		case ')', ']', '}':
			opening := map[byte]string{')': "(", ']': "[", '}': "{"}[last]
			if strings.Count(link, opening) >= strings.Count(link, string(last)) {
				return link
			}
		default:
			return link
		}
		link = link[:len(link)-1]
	}
	return link
}

// leftOpen reports whether a formatting mark is still open at the end of this part of a
// line. One opens before a word and closes after one; inside a word it is a character.
func leftOpen(line string, mark rune) bool {
	open := false
	runes := []rune(line)
	word := func(r rune) bool { return unicode.IsLetter(r) || unicode.IsDigit(r) }
	for i, r := range runes {
		if r != mark {
			continue
		}
		// What follows the line's end is the link.
		before, after := ' ', 'h'
		if i > 0 {
			before = runes[i-1]
		}
		if i < len(runes)-1 {
			after = runes[i+1]
		}
		switch {
		case open:
			open = unicode.IsSpace(before) || word(after)
		default:
			open = !word(before) && !unicode.IsSpace(after)
		}
	}
	return open
}

// linkCards fetches what a card is made of.
type linkCards struct {
	client *http.Client
	// oembed is where a YouTube video is asked about.
	oembed string
	// drawing is the turn a picture waits for to be decoded and scaled. One at a time for
	// the whole instance: each holds its pixels several times over in memory, and sessions
	// that send links at the same moment would hold that much each.
	drawing chan struct{}

	mu sync.Mutex
	// kept is what was last learned, by link, and by site for one that did not answer.
	kept map[string]keptCard
}

// linkCard is a card ready to go out.
type linkCard struct {
	title, description string
	picture            *cardPicture
}

type keptCard struct {
	card  *linkCard
	err   error
	until time.Time
}

// of is the card for a link: the one kept from the last time, or a new one. A site that
// did not answer is not asked about its other pages either until its failure is forgotten.
func (c *linkCards) of(ctx context.Context, link string) (*linkCard, error) {
	site := ""
	if address, err := url.Parse(link); err == nil {
		site = strings.ToLower(address.Host)
	}
	for _, key := range []string{link, site} {
		if kept, ok := c.recall(key); ok {
			return kept.card, kept.err
		}
	}
	page, err := c.describe(ctx, link)
	switch {
	case errors.Is(err, context.Canceled):
		// The send was called off, which says nothing about the page.
		return nil, err
	case errors.Is(err, errNoCard):
		c.keep(link, keptCard{err: err}, failureKept)
		return nil, err
	case err != nil:
		c.keep(site, keptCard{err: err}, failureKept)
		return nil, err
	}
	card := &linkCard{title: page.title, description: page.description, picture: c.picture(ctx, page.pictures)}
	lasts := cardKept
	if card.picture == nil && len(page.pictures) > 0 {
		lasts = failureKept
	}
	c.keep(link, keptCard{card: card}, lasts)
	return card, nil
}

func (c *linkCards) recall(key string) (keptCard, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	kept, ok := c.kept[key]
	return kept, ok && time.Now().Before(kept.until)
}

// keep remembers an answer, in the place of the one closest to being forgotten when there
// are too many.
func (c *linkCards) keep(key string, answer keptCard, lasts time.Duration) {
	answer.until = time.Now().Add(lasts)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.kept == nil {
		c.kept = make(map[string]keptCard, maxKeptCards)
	}
	if _, ok := c.kept[key]; !ok && len(c.kept) >= maxKeptCards {
		oldest := ""
		for other := range c.kept {
			if oldest == "" || c.kept[other].until.Before(c.kept[oldest].until) {
				oldest = other
			}
		}
		delete(c.kept, oldest)
	}
	c.kept[key] = answer
}

// newLinkCards is the one sessions use, which only reaches the public internet.
func newLinkCards() *linkCards {
	return &linkCards{
		client:  &http.Client{Transport: linkTransport, CheckRedirect: followingALink},
		oembed:  youtubeOEmbed,
		drawing: make(chan struct{}, 1),
	}
}

// linkTransport is what a link's page and picture are fetched over.
//
// Not fetchTransport, and the difference is who wrote the address. That one fetches what
// the client names on its own network. A link is text: an operator pasted it, or an agent
// repeated what a contact said, and the title of whatever answers is sent back to that
// contact. So this one dials public addresses and nothing else, checked on the address
// actually dialled, which covers a name that resolves to a private one and every redirect.
// WAC_MEDIA_FETCH_HOSTS does not apply: it says which hosts of the operator's own network
// are open, and none of that network is reachable from here.
//
// No proxy, for the reason on fetchTransport. Connections are not kept: the next link is
// to somewhere else.
var linkTransport = &http.Transport{
	DialContext: (&net.Dialer{
		Timeout: linkCardBudget,
		Control: refusePrivateAddress,
	}).DialContext,
	ForceAttemptHTTP2:   true,
	DisableKeepAlives:   true,
	TLSHandshakeTimeout: linkCardBudget,
}

// refusePrivateAddress is the dial linkTransport is built on.
func refusePrivateAddress(_, address string, _ syscall.RawConn) error {
	parsed, err := netip.ParseAddrPort(address)
	if err != nil || !publicAddress(parsed.Addr()) {
		return errPrivateAddress
	}
	return nil
}

// notPublic is what global unicast still contains and the internet does not serve: shared,
// reserved and documentation ranges, and the IPv6 prefixes that carry an IPv4 address
// inside them, which would otherwise be a way around the IPv4 half of this list.
var notPublic = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("192.0.0.0/24"),
	netip.MustParsePrefix("192.0.2.0/24"),
	netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("198.51.100.0/24"),
	netip.MustParsePrefix("203.0.113.0/24"),
	netip.MustParsePrefix("240.0.0.0/4"),
	netip.MustParsePrefix("2001::/23"),
	netip.MustParsePrefix("2001:db8::/32"),
	netip.MustParsePrefix("2002::/16"),
}

// publicIPv6 is the only IPv6 space allocated to the internet.
var publicIPv6 = netip.MustParsePrefix("2000::/3")

// publicAddress reports whether an address is one on the public internet.
func publicAddress(address netip.Addr) bool {
	address = address.Unmap()
	if !address.IsGlobalUnicast() || address.IsPrivate() {
		return false
	}
	if address.Is6() && !publicIPv6.Contains(address) {
		return false
	}
	for _, reserved := range notPublic {
		if reserved.Contains(address) {
			return false
		}
	}
	return true
}

// followingALink is the redirect policy of a link: as many hops as a file is given, over
// HTTP only, and without telling the next host the address that led to it.
func followingALink(hop *http.Request, via []*http.Request) error {
	if len(via) > fetchRedirects {
		return errTooManyRedirects
	}
	hop.Header.Del("Referer")
	return overHTTP(hop.URL)
}

// describe answers what a link's page says about itself.
func (c *linkCards) describe(ctx context.Context, link string) (*linkPage, error) {
	address, err := url.Parse(link)
	if err != nil {
		return nil, errNoCard
	}
	var page *linkPage
	if youtubeVideo(address) {
		page, err = c.describeVideo(ctx, link)
	} else {
		page, err = c.describePage(ctx, link)
	}
	if err != nil {
		return nil, err
	}
	page.title = cardText(page.title, maxCardTitle)
	page.description = cardText(page.description, maxCardDescription)
	if page.title == "" {
		return nil, errNoCard
	}
	return page, nil
}

// get asks for an address and answers the response when it is a good one of a type asked
// for.
func (c *linkCards) get(ctx context.Context, address string, wanted func(mediatype string) bool) (*http.Response, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, address, http.NoBody)
	if err != nil {
		return nil, errNoCard
	}
	request.Header.Set("User-Agent", linkCardAgent)
	answer, err := c.client.Do(request)
	if err != nil {
		return nil, fmt.Errorf("fetch what a link points at: %w", err)
	}
	mediatype, _, _ := mime.ParseMediaType(answer.Header.Get("Content-Type"))
	if answer.StatusCode != http.StatusOK || !wanted(mediatype) {
		_ = answer.Body.Close()
		return nil, errNoCard
	}
	return answer, nil
}

// describePage reads the head of an HTML page.
func (c *linkCards) describePage(ctx context.Context, link string) (*linkPage, error) {
	answer, err := c.get(ctx, link, func(mediatype string) bool {
		return mediatype == "text/html" || mediatype == "application/xhtml+xml"
	})
	if err != nil {
		return nil, err
	}
	defer func() { _ = answer.Body.Close() }()
	body, err := charset.NewReader(io.LimitReader(answer.Body, maxPageBytes), answer.Header.Get("Content-Type"))
	if err != nil {
		return nil, fmt.Errorf("read what a link points at: %w", err)
	}
	// Relative to where the redirects ended, which is the page that was read.
	return readHead(body, answer.Request.URL), nil
}

// readHead collects a page's own description of itself: Open Graph first, which is written
// for exactly this, then the Twitter card, then the plain title and description.
func readHead(body io.Reader, base *url.URL) *linkPage {
	said := map[string]string{}
	keep := func(name, value string) {
		if value = strings.TrimSpace(value); value != "" && said[name] == "" {
			said[name] = value
		}
	}
	tokens := html.NewTokenizer(body)
	for reading := true; reading; {
		switch tokens.Next() {
		case html.ErrorToken:
			reading = false
		case html.EndTagToken:
			name, _ := tokens.TagName()
			reading = string(name) != "head"
		case html.StartTagToken, html.SelfClosingTagToken:
			token := tokens.Token()
			switch token.Data {
			case "body":
				reading = false
			case "title":
				if tokens.Next() == html.TextToken {
					keep("title", tokens.Token().Data)
				}
			case "meta":
				name, content := metaOf(&token)
				keep(name, content)
			}
		}
	}

	page := &linkPage{
		title:       firstSaid(said, "og:title", "twitter:title", "title"),
		description: firstSaid(said, "og:description", "twitter:description", "description"),
	}
	picture := firstSaid(said, "og:image:secure_url", "og:image", "og:image:url", "twitter:image", "twitter:image:src")
	if address, err := base.Parse(picture); err == nil && picture != "" {
		page.pictures = []string{address.String()}
	}
	return page
}

// metaOf is the name and the content of a meta tag, whichever attribute names it: Open
// Graph uses `property`, everything else `name`, and pages mix the two up.
func metaOf(token *html.Token) (name, content string) {
	for _, attribute := range token.Attr {
		switch attribute.Key {
		case "property", "name":
			if name == "" {
				name = strings.ToLower(strings.TrimSpace(attribute.Val))
			}
		case "content":
			content = attribute.Val
		}
	}
	return name, content
}

func firstSaid(said map[string]string, names ...string) string {
	for _, name := range names {
		if said[name] != "" {
			return said[name]
		}
	}
	return ""
}

// youtubeVideo reports whether an address is a YouTube video's.
func youtubeVideo(address *url.URL) bool {
	path := strings.Trim(address.Path, "/")
	switch strings.ToLower(address.Hostname()) {
	case "youtu.be":
		return path != ""
	case "youtube.com", "www.youtube.com", "m.youtube.com", "music.youtube.com":
		return path == "watch" && address.Query().Get("v") != "" ||
			strings.HasPrefix(path, "shorts/") || strings.HasPrefix(path, "live/")
	default:
		return false
	}
}

// describeVideo asks YouTube about a video.
func (c *linkCards) describeVideo(ctx context.Context, link string) (*linkPage, error) {
	answer, err := c.get(ctx, c.oembed+"?format=json&url="+url.QueryEscape(link), func(mediatype string) bool {
		return mediatype == "application/json"
	})
	if err != nil {
		return nil, err
	}
	defer func() { _ = answer.Body.Close() }()
	var video struct {
		Title     string `json:"title"`
		Author    string `json:"author_name"`
		Thumbnail string `json:"thumbnail_url"`
	}
	if err := json.NewDecoder(io.LimitReader(answer.Body, maxPageBytes)).Decode(&video); err != nil {
		return nil, errNoCard
	}
	page := &linkPage{title: video.Title, description: video.Author}
	if video.Thumbnail != "" {
		// The one it names is 4:3, with black bars above and below a video that is not.
		// The full one has none, and older uploads do not have it.
		if full := strings.Replace(video.Thumbnail, "/hqdefault.", "/maxresdefault.", 1); full != video.Thumbnail {
			page.pictures = append(page.pictures, full)
		}
		page.pictures = append(page.pictures, video.Thumbnail)
	}
	return page, nil
}

// cardPicture is a page's picture in the two sizes a card carries it in.
type cardPicture struct {
	inline []byte
	// large is nil for a picture too small to fill a large card, and size is large's.
	large []byte
	size  image.Point
}

// picture is the first of these addresses that answers a picture, or nil.
func (c *linkCards) picture(ctx context.Context, addresses []string) *cardPicture {
	for _, address := range addresses {
		raw, err := c.fetchPicture(ctx, address)
		if err != nil {
			continue
		}
		if picture, err := c.drawn(ctx, raw); err == nil {
			return picture
		}
	}
	return nil
}

func (c *linkCards) fetchPicture(ctx context.Context, address string) ([]byte, error) {
	answer, err := c.get(ctx, address, func(mediatype string) bool { return strings.HasPrefix(mediatype, "image/") })
	if err != nil {
		return nil, err
	}
	defer func() { _ = answer.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(answer.Body, maxPictureBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read a link's picture: %w", err)
	}
	if len(raw) > maxPictureBytes {
		return nil, errNoCard
	}
	return raw, nil
}

// drawn is a picture file in the sizes of a card, once its turn comes: see
// linkCards.drawing. The work itself does not stop halfway, so the time left is asked
// before each part of it.
func (c *linkCards) drawn(ctx context.Context, raw []byte) (*cardPicture, error) {
	// The size is asked before the pixels are: see maxPicturePixels.
	size, _, err := image.DecodeConfig(bytes.NewReader(raw))
	if err != nil || size.Width <= 0 || size.Height <= 0 || size.Width > maxPicturePixels/size.Height {
		return nil, errNoCard
	}
	select {
	case c.drawing <- struct{}{}:
		defer func() { <-c.drawing }()
	case <-ctx.Done():
		return nil, fmt.Errorf("wait to draw a link's picture: %w", ctx.Err())
	}
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("draw a link's picture: %w", err)
	}
	picture, _, err := image.Decode(bytes.NewReader(raw))
	if err != nil {
		return nil, errNoCard
	}
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("draw a link's picture: %w", err)
	}
	var made cardPicture
	if size.Width >= largeCardWidth {
		// The small one is drawn from the large one, which has all the detail it can show.
		large := scaled(picture, uploadedSide)
		if made.large, err = encoded(large); err != nil {
			return nil, err
		}
		picture, made.size = large, large.Bounds().Size()
	}
	if made.inline, err = encoded(scaled(picture, inlineSide)); err != nil {
		return nil, err
	}
	return &made, nil
}

// scaled is a picture with no side longer than this. A smaller one is not enlarged. Drawn
// over white, which is what a transparent logo is made for; JPEG has no transparency and
// would show it on black.
func scaled(picture image.Image, side int) image.Image {
	from := picture.Bounds()
	size := from.Size()
	if longest := max(size.X, size.Y); longest > side {
		size = image.Pt(max(1, size.X*side/longest), max(1, size.Y*side/longest))
	}
	canvas := image.NewRGBA(image.Rectangle{Max: size})
	draw.Draw(canvas, canvas.Bounds(), image.White, image.Point{}, draw.Src)
	draw.CatmullRom.Scale(canvas, canvas.Bounds(), picture, from, draw.Over, nil)
	return canvas
}

func encoded(picture image.Image) ([]byte, error) {
	var out bytes.Buffer
	if err := jpeg.Encode(&out, picture, &jpeg.Options{Quality: 80}); err != nil {
		return nil, fmt.Errorf("encode a link's picture: %w", err)
	}
	return out.Bytes(), nil
}

// cardText is a page's text as a card carries it: on one line, no longer than this many
// characters, and valid UTF-8, which the message cannot be encoded without.
func cardText(text string, limit int) string {
	text = strings.Join(strings.Fields(strings.ToValidUTF8(text, "")), " ")
	if runes := []rune(text); len(runes) > limit {
		return strings.TrimSpace(string(runes[:limit-1])) + "…"
	}
	return text
}
