package whatsmeow

import (
	"bytes"
	"context"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"

	"github.com/coder/websocket"
	"github.com/pion/dtls/v3"
	"github.com/pion/dtls/v3/pkg/crypto/selfsign"
	"github.com/pion/sctp"
	"github.com/purpshell/meowcaller"
	"github.com/purpshell/meowcaller/mlow"
	"github.com/rs/zerolog"
	wm "go.mau.fi/whatsmeow"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/socket"
	waTypes "go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/util/gcmutil"
	"go.mau.fi/whatsmeow/util/keys"
	waLog "go.mau.fi/whatsmeow/util/log"

	"github.com/fazer-ai/whatsapp-connector/internal/testwait"
)

// callWire is WhatsApp's end of one client's socket: it reads every stanza the client
// writes and writes stanzas the client dispatches, over the real framing and through the
// real node handlers. What meowcaller does with a call is decided on raw stanzas and shown
// in the ones it sends, so neither is visible from the event dispatch the other call tests
// drive.
type callWire struct {
	t      *testing.T
	client *wm.Client
	self   waTypes.JID

	conn     *websocket.Conn
	readKey  cipher.AEAD
	writeKey cipher.AEAD
	writeMu  sync.Mutex
	written  uint32

	mu   sync.Mutex
	sent []waBinary.Node
	// onNode, when set, sees every stanza the client writes, before it is recorded.
	onNode func(waBinary.Node)
	// identities answers a pre-key query, by user.
	identities map[string]waBinary.Node
}

var (
	theLine    = waTypes.JID{User: "182736451928301", Device: 12, Server: waTypes.HiddenUserServer}
	theContact = waTypes.JID{User: "182736451928302", Server: waTypes.HiddenUserServer}
)

// wireUp connects a client to a WhatsApp of the test's own, past the handshake.
func wireUp(t *testing.T, client *wm.Client, self waTypes.JID) *callWire {
	t.Helper()
	client.Store.LID = self
	w := &callWire{t: t, client: client, self: self, identities: map[string]waBinary.Node{}}

	// The Noise transport keys with nothing mixed in: both ends derive them from the
	// pattern, which is all the framing needs.
	derived, err := hkdf.Key(sha256.New, nil, []byte(socket.NoiseStartPattern), "", 64)
	if err != nil {
		t.Fatalf("derive the transport keys: %v", err)
	}
	fromClient, toClient := derived[:32], derived[32:]
	if w.readKey, err = gcmutil.Prepare(fromClient); err != nil {
		t.Fatalf("read key: %v", err)
	}
	if w.writeKey, err = gcmutil.Prepare(toClient); err != nil {
		t.Fatalf("write key: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	accepted := make(chan *websocket.Conn, 1)
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(rw, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
		if err != nil {
			return
		}
		conn.SetReadLimit(-1)
		accepted <- conn
		<-ctx.Done()
	}))
	frames := socket.NewFrameSocket(waLog.Noop, http.DefaultClient)
	frames.URL = "ws" + strings.TrimPrefix(server.URL, "http")
	if err := frames.Connect(ctx); err != nil {
		t.Fatalf("connect: %v", err)
	}
	w.conn = <-accepted

	queue := make(chan *waBinary.Node, 64)
	//nolint:staticcheck // SA1019: a connect without WhatsApp's certificate has no public way in
	internals := client.DangerousInternals()
	noise := socket.NewNoiseHandshake()
	noise.Start(socket.NoiseStartPattern, frames.Header)
	// The connection's preamble goes ahead of the handshake, which this one skips.
	frames.Header = nil
	sock, err := noise.Finish(frames, internals.MakeFrameHandler(queue),
		func(context.Context, *socket.NoiseSocket, bool) {})
	if err != nil {
		t.Fatalf("noise socket: %v", err)
	}
	field := reflect.ValueOf(client).Elem().FieldByName("socket")
	*(**socket.NoiseSocket)(unsafe.Pointer(field.UnsafeAddr())) = sock

	var running sync.WaitGroup
	running.Go(func() { internals.HandlerQueueLoop(ctx, ctx, queue, make(chan struct{})) })
	running.Go(func() { w.read(ctx) })
	t.Cleanup(func() {
		cancel()
		frames.Close(0)
		running.Wait()
		server.Close()
	})
	return w
}

func nonce(count uint32) []byte {
	iv := make([]byte, 12)
	binary.BigEndian.PutUint32(iv[8:], count)
	return iv
}

func (w *callWire) read(ctx context.Context) {
	for count := uint32(0); ; count++ {
		_, frame, err := w.conn.Read(ctx)
		if err != nil {
			return
		}
		plain, err := w.readKey.Open(nil, nonce(count), frame[socket.FrameLengthSize:], nil)
		if err != nil {
			w.t.Errorf("decrypt a frame from the client: %v", err)
			return
		}
		unpacked, err := waBinary.Unpack(plain)
		if err != nil {
			w.t.Errorf("unpack a frame from the client: %v", err)
			return
		}
		node, err := waBinary.Unmarshal(unpacked)
		if err != nil {
			w.t.Errorf("decode a stanza from the client: %v", err)
			return
		}
		if node.Tag == "iq" {
			w.answer(node)
			continue
		}
		w.mu.Lock()
		w.sent = append(w.sent, *node)
		onNode := w.onNode
		w.mu.Unlock()
		if onNode != nil {
			onNode(*node)
		}
	}
}

func (w *callWire) deliver(node waBinary.Node) {
	payload, err := waBinary.Marshal(node)
	if err != nil {
		w.t.Errorf("encode a stanza for the client: %v", err)
		return
	}
	w.writeMu.Lock()
	defer w.writeMu.Unlock()
	sealed := w.writeKey.Seal(nil, nonce(w.written), payload, nil)
	w.written++
	frame := append([]byte{byte(len(sealed) >> 16), byte(len(sealed) >> 8), byte(len(sealed))}, sealed...)
	// Fails only once the test is over and the socket is gone.
	_ = w.conn.Write(context.Background(), websocket.MessageBinary, frame)
}

// answer resolves the two queries placing a call makes: the contact's devices, which are
// its phone alone, and a pre-key bundle for one.
func (w *callWire) answer(iq *waBinary.Node) {
	result := waBinary.Node{Tag: "iq", Attrs: waBinary.Attrs{
		"id": iq.Attrs["id"], "type": "result", "from": waTypes.ServerJID,
	}}
	for _, query := range iq.GetChildren() {
		var users []waBinary.Node
		switch query.Tag {
		case "usync":
			list := query.GetChildByTag("list")
			for _, user := range list.GetChildren() {
				users = append(users, waBinary.Node{Tag: "user", Attrs: waBinary.Attrs{"jid": user.Attrs["jid"]},
					Content: []waBinary.Node{{Tag: "devices", Content: []waBinary.Node{{Tag: "device-list",
						Content: []waBinary.Node{{Tag: "device", Attrs: waBinary.Attrs{"id": "0"}}}}}}}})
			}
			result.Content = []waBinary.Node{{Tag: "usync", Content: []waBinary.Node{{Tag: "list", Content: users}}}}
		case "key":
			for _, user := range query.GetChildren() {
				jid := user.AttrGetter().JID("jid")
				if bundle, ok := w.identities[jid.User]; ok {
					bundle.Attrs = waBinary.Attrs{"jid": jid}
					users = append(users, bundle)
				}
			}
			result.Content = []waBinary.Node{{Tag: "list", Content: users}}
		}
	}
	w.deliver(result)
}

// preKeys is the bundle WhatsApp hands out for a device, with no one-time key in it.
func preKeys(registration uint32, identity *keys.KeyPair, signed *keys.PreKey) waBinary.Node {
	return waBinary.Node{Tag: "user", Content: []waBinary.Node{
		{Tag: "registration", Content: binary.BigEndian.AppendUint32(nil, registration)},
		{Tag: "identity", Content: identity.Pub[:]},
		{Tag: "skey", Content: []waBinary.Node{
			{Tag: "id", Content: binary.BigEndian.AppendUint32(nil, signed.KeyID)[1:]},
			{Tag: "value", Content: signed.Pub[:]},
			{Tag: "signature", Content: signed.Signature[:]},
		}},
	}}
}

// calls returns the call stanzas the client wrote for a call, by the tag of what they say,
// in the order they were written.
func (w *callWire) calls(callID string) []waBinary.Node {
	w.mu.Lock()
	defer w.mu.Unlock()
	var out []waBinary.Node
	for i := range w.sent {
		if w.sent[i].Tag != "call" {
			continue
		}
		for _, child := range w.sent[i].GetChildren() {
			if child.AttrGetter().OptionalString("call-id") == callID {
				out = append(out, child)
			}
		}
	}
	return out
}

func (w *callWire) said(callID string) []string {
	var tags []string
	for _, node := range w.calls(callID) {
		tags = append(tags, node.Tag)
	}
	return tags
}

// heldLog stops the client on its way to writing the first stanza that holds a text, which
// whatsmeow logs right before the write.
type heldLog struct {
	waLog.Logger
	text             string
	once             sync.Once
	writing, release chan struct{}
}

func (l *heldLog) Debugf(format string, args ...any) {
	if strings.Contains(fmt.Sprintf(format, args...), l.text) {
		l.once.Do(func() {
			close(l.writing)
			<-l.release
		})
	}
}

// holdsBack stops the first write of a stanza holding text until release is called, and
// closes writing once the client is there.
func (w *callWire) holdsBack(text string) (writing <-chan struct{}, release func()) {
	log := &heldLog{Logger: waLog.Noop, text: text, writing: make(chan struct{}), release: make(chan struct{})}
	field := reflect.ValueOf(w.client).Elem().FieldByName("sendLog")
	*(*waLog.Logger)(unsafe.Pointer(field.UnsafeAddr())) = log
	release = sync.OnceFunc(func() { close(log.release) })
	w.t.Cleanup(release)
	return log.writing, release
}

// settled returns once the client dispatched everything delivered before it and wrote what
// that made it write: whatsmeow acks a stanza after handling it, and the acks of a call's
// stanzas follow the queued writes of the ones before only by chance, so the write queue is
// flushed with a stanza of its own, one meowcaller acks through that queue.
func (w *callWire) settled() {
	w.t.Helper()
	marker := "settled-" + strconv.Itoa(w.count())
	w.deliver(waBinary.Node{Tag: "call",
		Attrs:   waBinary.Attrs{"id": marker, "from": theContact, "t": "1755440000"},
		Content: []waBinary.Node{{Tag: "user_action", Attrs: waBinary.Attrs{"call-id": marker, "call-creator": theContact}}},
	})
	eventually(w.t, "the client works through what it was sent", func() bool {
		w.mu.Lock()
		defer w.mu.Unlock()
		for i := range w.sent {
			if w.sent[i].Tag == "ack" && w.sent[i].AttrGetter().OptionalString("id") == marker {
				return true
			}
		}
		return false
	})
}

func (w *callWire) count() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.sent)
}

func eventually(t *testing.T, what string, holds func() bool) {
	t.Helper()
	deadline := time.Now().Add(testwait.Budget)
	for time.Now().Before(deadline) {
		if holds() {
			return
		}
		time.Sleep(testwait.Poll)
	}
	t.Fatalf("never happened: %s", what)
}

// about is a call stanza somebody sends about a call.
func about(from waTypes.JID, tag, callID string, creator waTypes.JID, extra waBinary.Attrs, children ...waBinary.Node) waBinary.Node {
	attrs := waBinary.Attrs{"call-id": callID, "call-creator": creator}
	for name, value := range extra {
		attrs[name] = value
	}
	return waBinary.Node{Tag: "call",
		Attrs:   waBinary.Attrs{"id": tag + "-" + callID, "from": from, "t": strconv.FormatInt(time.Now().Unix(), 10)},
		Content: []waBinary.Node{{Tag: tag, Attrs: attrs, Content: children}},
	}
}

// wiredCaller is meowcaller on a wired client, with what became of its calls.
type wiredCaller struct {
	*callWire
	caller *meowcaller.Client
	opened chan *meowcaller.Call
	ended  chan string
}

func wiredClient(t *testing.T, phone string, self waTypes.JID, opts ...meowcaller.Option) *wiredCaller {
	t.Helper()
	// The test session's first client carries no meowcaller, which leaves room for one the
	// test holds.
	session, _ := newTestSession(t, phone)
	client := session.current()
	c := &wiredCaller{
		caller: meowcaller.NewClient(client, append([]meowcaller.Option{meowcaller.WithLogger(zerolog.Nop())}, opts...)...),
		opened: make(chan *meowcaller.Call, 4), ended: make(chan string, 4),
	}
	c.caller.OnIncomingCall(func(call *meowcaller.Call) {
		call.OnEnd(func(reason string) { c.ended <- reason })
		c.opened <- call
	})
	c.callWire = wireUp(t, client, self)
	return c
}

// place calls the contact, whose phone is the one device it has.
func (c *wiredCaller) place(t *testing.T) *meowcaller.Call {
	t.Helper()
	if _, known := c.identities[theContact.User]; !known {
		identity := keys.NewKeyPair()
		c.identities[theContact.User] = preKeys(7, identity, identity.CreateSignedPreKey(1))
	}
	ctx, cancel := context.WithTimeout(t.Context(), testwait.Budget)
	defer cancel()
	call, err := c.caller.Call(ctx, theContact.String())
	if err != nil {
		t.Fatalf("place the call: %v", err)
	}
	call.OnEnd(func(reason string) { c.ended <- reason })
	return call
}

func (c *wiredCaller) endsWith(t *testing.T, want string) {
	t.Helper()
	select {
	case got := <-c.ended:
		if got != want {
			t.Fatalf("the call ended as %q, want %q", got, want)
		}
	case <-time.After(testwait.Budget):
		t.Fatalf("the call never ended, want %q", want)
	}
}

func (c *wiredCaller) stillUp(t *testing.T, call *meowcaller.Call) {
	t.Helper()
	c.settled()
	if state := call.State(); state == meowcaller.CallPhaseEnded {
		t.Fatalf("the call ended, as %q", <-c.ended)
	}
}

func errorAck(callID, ackType, code string) waBinary.Node {
	return waBinary.Node{Tag: "ack",
		Attrs:   waBinary.Attrs{"class": "call", "type": ackType, "error": code, "from": theContact, "id": "1"},
		Content: []waBinary.Node{{Tag: "error", Attrs: waBinary.Attrs{"call-id": callID, "code": code}}},
	}
}

// What ends a placed call before anybody answers. Only the contact's phone is rung, so its
// refusal of any kind ends the call, and nobody else's does.
func TestWhatEndsAPlacedCall(t *testing.T) {
	t.Parallel()

	web := theContact
	web.Device = 9
	ownPhone := waTypes.NewJID(theLine.User, waTypes.HiddenUserServer)
	ownNumber := waTypes.NewJID("5511999990001", waTypes.DefaultUserServer)
	ownHosted := waTypes.JID{User: theLine.User, Device: 99, Server: waTypes.HostedLIDServer}
	ownHostedNumber := waTypes.JID{User: "5511999990001", Device: 99, Server: waTypes.HostedServer}
	refusal := func(from waTypes.JID, reason string) func(string) waBinary.Node {
		return func(id string) waBinary.Node {
			extra := waBinary.Attrs{}
			if reason != "" {
				extra["reason"] = reason
			}
			return about(from, "reject", id, theLine, extra)
		}
	}
	for name, test := range map[string]struct {
		arrives func(callID string) waBinary.Node
		// ended is what the call ends as, empty for one that goes on.
		ended string
	}{
		"the phone declines":                 {refusal(theContact, ""), "rejected"},
		"the phone is on another call":       {refusal(theContact, "busy"), "rejected"},
		"the phone cannot read the call key": {refusal(theContact, "enc"), "rejected"},
		"the phone, named by its number, is on another call": {
			refusal(waTypes.NewJID("5541999990000", waTypes.DefaultUserServer), "busy"), "rejected",
		},
		"a device that was not rung is on another call":           {refusal(web, "busy"), ""},
		"another device of this account declines":                 {refusal(ownPhone, ""), ""},
		"another device of this account is on another call":       {refusal(ownPhone, "busy"), ""},
		"a device of this account, named by its number, declines": {refusal(ownNumber, ""), ""},
		"the hosted device of this account declines":              {refusal(ownHosted, ""), ""},
		"the hosted device, named by its number, declines":        {refusal(ownHostedNumber, ""), ""},
		"the server refuses the offer": {
			func(id string) waBinary.Node { return errorAck(id, "offer", "403") }, "server:403",
		},
		"the server refuses a later stanza": {
			func(id string) waBinary.Node { return errorAck(id, "mute_v2", "400") }, "",
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			line := wiredClient(t, "5511999990001", theLine)
			call := line.place(t)

			line.deliver(test.arrives(call.ID()))

			if test.ended == "" {
				line.stillUp(t, call)
				return
			}
			line.endsWith(t, test.ended)
		})
	}
}

// Another of the callee's devices refusing says nothing about the one that answered.
func TestARefusalAfterTheAnswerEndsNothing(t *testing.T) {
	t.Parallel()
	line := wiredClient(t, "5511999990001", theLine)
	call := line.place(t)
	line.deliver(about(theContact, "preaccept", call.ID(), theLine, nil))
	line.deliver(about(theContact, "accept", call.ID(), theLine, nil))
	eventually(t, "the call is answered", func() bool { return call.State() == meowcaller.CallPhaseConnecting })

	line.deliver(about(theContact, "reject", call.ID(), theLine, waBinary.Attrs{"reason": "busy"}))
	line.deliver(about(waTypes.NewJID(theLine.User, waTypes.HiddenUserServer), "reject", call.ID(), theLine, nil))

	line.stillUp(t, call)
}

// received is a call the contact places to the line, its key readable by the line.
func (c *wiredCaller) received(t *testing.T, callID string, contact *wiredCaller, extra waBinary.Attrs) {
	t.Helper()
	c.deliver(c.offerFrom(t, callID, contact, extra))
}

// offerFrom is the offer the contact's own client writes, as WhatsApp hands it to the line.
func (c *wiredCaller) offerFrom(t *testing.T, callID string, contact *wiredCaller, wrapper waBinary.Attrs) waBinary.Node {
	t.Helper()
	bundle := c.client.Store
	contact.identities[c.self.User] = preKeys(bundle.RegistrationID, bundle.IdentityKey, bundle.SignedPreKey)
	placed, err := contact.caller.Call(t.Context(), waTypes.NewJID(c.self.User, waTypes.HiddenUserServer).String())
	if err != nil {
		t.Fatalf("the contact's call: %v", err)
	}
	var offer waBinary.Node
	eventually(t, "the contact's offer is written", func() bool {
		said := contact.calls(placed.ID())
		if len(said) == 0 {
			return false
		}
		offer = said[0]
		return true
	})
	offer.Attrs["call-id"] = callID
	node := waBinary.Node{Tag: "call", Attrs: waBinary.Attrs{
		"id": "offer-" + callID, "from": contact.self, "t": strconv.FormatInt(time.Now().Unix(), 10),
	}, Content: []waBinary.Node{offer}}
	for name, value := range wrapper {
		node.Attrs[name] = value
	}
	return node
}

func (c *wiredCaller) rings(t *testing.T) *meowcaller.Call {
	t.Helper()
	select {
	case call := <-c.opened:
		return call
	case <-time.After(testwait.Budget):
		t.Fatal("the call never rang")
		return nil
	}
}

// An answer that overtakes the preaccept is one the caller's phone drops, and the call it
// answers stays up when the server or another of the line's own devices refuses something.
func TestAnsweringAReceivedCall(t *testing.T) {
	t.Parallel()
	contact := wiredClient(t, "5541999990000", theContact)
	line := wiredClient(t, "5511999990001", theLine)
	writing, release := line.holdsBack("<preaccept")
	line.received(t, "CALLIN1", contact, nil)
	call := line.rings(t)
	<-writing
	answered := make(chan error, 1)
	go func() { answered <- call.Answer() }()
	select {
	case err := <-answered:
		t.Fatalf("the answer went out ahead of the preaccept (%v)", err)
	case <-time.After(10 * testwait.Poll):
	}
	release()
	if err := <-answered; err != nil {
		t.Fatalf("answer: %v", err)
	}
	line.settled()
	if said := line.said("CALLIN1"); !reflect.DeepEqual(said, []string{"preaccept", "accept"}) {
		t.Fatalf("the client said %v, want the preaccept and then the accept", said)
	}

	line.deliver(errorAck("CALLIN1", "accept", "400"))
	line.stillUp(t, call)

	ownPhone := waTypes.NewJID(theLine.User, waTypes.HiddenUserServer)
	line.deliver(about(ownPhone, "reject", "CALLIN1", theContact, nil))
	line.stillUp(t, call)

	line.deliver(about(theContact, "reject", "CALLIN1", theContact, nil))
	line.stillUp(t, call)

	line.deliver(about(theContact, "terminate", "CALLIN1", theContact, waBinary.Attrs{"reason": "timeout"}))
	line.endsWith(t, "timeout")
}

// A call WhatsApp held while the connector was away has nobody behind it any more: it does
// not ring, and nothing is said about it.
func TestACallThatWaitedInTheQueueDoesNotRing(t *testing.T) {
	t.Parallel()
	for name, test := range map[string]struct {
		queued string
		rings  bool
	}{
		"delivered as it was placed":          {"0", true},
		"held for less than the caller waits": {"29", true},
		"held for longer":                     {"30", false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			contact := wiredClient(t, "5541999990000", theContact)
			line := wiredClient(t, "5511999990001", theLine)
			line.received(t, "CALLIN2", contact, waBinary.Attrs{"e": test.queued})
			if test.rings {
				line.rings(t)
				return
			}
			line.settled()
			if len(line.opened) != 0 {
				t.Fatal("the call rang")
			}
			if said := line.said("CALLIN2"); len(said) != 0 {
				t.Fatalf("the client said %v about a call that is over", said)
			}
		})
	}
}

// The session's own gate, on the client a rebuild gives it: a voice call it answers is
// preaccepted, and one it does not is left alone, with nothing said that would join it.
func TestTheSessionPreacceptsOnlyTheCallsItAnswers(t *testing.T) {
	t.Parallel()
	for name, test := range map[string]struct {
		answers bool
		video   bool
		want    []string
	}{
		"a voice call on a session that answers":  {true, false, []string{"preaccept"}},
		"a voice call on a session that does not": {false, false, nil},
		"a video call on a session that answers":  {true, true, nil},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			session := newCallSession(t)
			if err := session.rebuild(t.Context()); err != nil {
				t.Fatalf("rebuild: %v", err)
			}
			session.setConnected(true)
			session.setCallPolicy(false, test.answers)
			line := &wiredCaller{callWire: wireUp(t, session.current(), theLine)}
			contact := wiredClient(t, "5541999990000", theContact)
			offer := line.offerFrom(t, "CALLIN3", contact, nil)
			if test.video {
				children := offer.GetChildren()
				children[0].Content = append(children[0].GetChildren(), waBinary.Node{Tag: "video", Attrs: waBinary.Attrs{"dec": "H264"}})
			}

			line.deliver(offer)
			line.settled()

			if said := line.said("CALLIN3"); !reflect.DeepEqual(said, test.want) {
				t.Fatalf("the client said %v, want %v", said, test.want)
			}
		})
	}
}

// relayServer is one of WhatsApp's media relays: it keeps the allocations it is sent and
// hands every other packet to the other parties.
type relayServer struct {
	addr *net.UDPAddr

	mu       sync.Mutex
	streams  []*sctp.Stream
	allocs   [][]byte
	swallows bool
}

func startRelay(t *testing.T) *relayServer {
	t.Helper()
	cert, err := selfsign.GenerateSelfSigned()
	if err != nil {
		t.Fatalf("relay certificate: %v", err)
	}
	listener, err := dtls.ListenWithOptions("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}, dtls.WithCertificates(cert))
	if err != nil {
		t.Fatalf("relay: %v", err)
	}
	r := &relayServer{addr: listener.Addr().(*net.UDPAddr)}
	var running sync.WaitGroup
	running.Go(func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			running.Go(func() { r.serve(conn) })
		}
	})
	t.Cleanup(func() {
		_ = listener.Close()
		r.mu.Lock()
		for _, stream := range r.streams {
			_ = stream.Close()
		}
		r.mu.Unlock()
	})
	return r
}

func (r *relayServer) serve(conn net.Conn) {
	defer func() { _ = conn.Close() }()
	association, err := sctp.ServerWithOptions(sctp.WithNetConn(conn), sctp.WithName("relay"))
	if err != nil {
		return
	}
	defer func() { _ = association.Close() }()
	stream, err := association.AcceptStream()
	if err != nil {
		return
	}
	stream.SetReliabilityParams(true, sctp.ReliabilityTypeRexmit, 0)
	r.mu.Lock()
	r.streams = append(r.streams, stream)
	r.mu.Unlock()
	packet := make([]byte, 64*1024)
	for {
		n, err := stream.Read(packet)
		if err != nil {
			return
		}
		r.mu.Lock()
		if packet[0]&0xc0 == 0 {
			r.allocs = append(r.allocs, bytes.Clone(packet[:n]))
		} else if !r.swallows {
			for _, other := range r.streams {
				if other != stream {
					_, _ = other.WriteSCTP(packet[:n], sctp.PayloadTypeWebRTCBinary)
				}
			}
		}
		r.mu.Unlock()
	}
}

func (r *relayServer) sawToken(token string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, alloc := range r.allocs {
		if bytes.Contains(alloc, []byte(token)) {
			return true
		}
	}
	return false
}

// relays is the <relay> WhatsApp puts in an offer and in its ack: the first relay's token
// is named by token_id, and the second, in another region, by xtoken_id.
func relays(callID string, first, second *relayServer) waBinary.Node {
	endpoint := func(r *relayServer, name, tokenAttr, token string) waBinary.Node {
		address := binary.BigEndian.AppendUint16(append([]byte(nil), r.addr.IP.To4()...), uint16(r.addr.Port))
		return waBinary.Node{Tag: "te2", Attrs: waBinary.Attrs{
			"relay_id": "1", "relay_name": name, tokenAttr: token, "auth_token_id": "1",
		}, Content: address}
	}
	return waBinary.Node{Tag: "relay", Attrs: waBinary.Attrs{"call-id": callID}, Content: []waBinary.Node{
		{Tag: "key", Content: []byte("a relay key of WhatsApp's")},
		{Tag: "token", Attrs: waBinary.Attrs{"id": "0"}, Content: []byte("token-of-the-first")},
		{Tag: "token", Attrs: waBinary.Attrs{"id": "1"}, Content: []byte("token-of-the-second")},
		endpoint(first, "gru1c01", "token_id", "0"),
		endpoint(second, "mia1c01", "xtoken_id", "1"),
	}}
}

// tone is a source of voice that never runs out.
type tone struct{ at int }

func (s *tone) ReadFrame() ([]float32, error) {
	frame := make([]float32, meowcaller.FrameSamples)
	for i := range frame {
		frame[i] = float32(0.5 * math.Sin(2*math.Pi*440*float64(s.at)/16000))
		s.at++
	}
	return frame, nil
}
func (*tone) Close() error { return nil }

// hears closes the channel once a call plays sound that is not silence.
func hears(call *meowcaller.Call) <-chan struct{} {
	heard := make(chan struct{})
	var once sync.Once
	call.Receive(meowcaller.SinkFunc(func(frame []float32) {
		for _, sample := range frame {
			if sample > 0.1 {
				once.Do(func() { close(heard) })
				return
			}
		}
	}))
	return heard
}

// between forwards one side's call stanzas to the other the way WhatsApp does, with the
// relays added to the offer and to the ack the caller gets for it.
func between(from, to *wiredCaller, first, second *relayServer) {
	from.mu.Lock()
	defer from.mu.Unlock()
	from.onNode = func(node waBinary.Node) {
		if node.Tag != "call" {
			return
		}
		said := node.GetChildren()[0]
		if said.Tag == "offer" {
			relay := relays(said.AttrGetter().String("call-id"), first, second)
			from.deliver(waBinary.Node{Tag: "ack", Attrs: waBinary.Attrs{
				"class": "call", "type": "offer", "id": node.Attrs["id"], "from": to.self,
			}, Content: []waBinary.Node{relay}})
			said.Content = append(append([]waBinary.Node(nil), said.GetChildren()...), relay)
		}
		to.deliver(waBinary.Node{Tag: "call", Attrs: waBinary.Attrs{
			"id": node.Attrs["id"], "from": from.self, "t": strconv.FormatInt(time.Now().Unix(), 10),
		}, Content: []waBinary.Node{said}})
	}
}

// A whole call between two clients, over relays of the test's own: the voice reaches each
// side, the caller says once that its microphone is open, both allocate on every relay the
// offer names with that relay's own token, and the call goes on over the second relay when
// the first stops carrying media.
func TestACallCarriesVoiceBothWaysOverEveryRelayItIsOffered(t *testing.T) {
	t.Parallel()
	// The codec builds its tables on first use with nothing guarding them, and the two
	// ends of this call share a process.
	mlow.LoadCcTables()
	contact := wiredClient(t, "5541999990000", theContact)
	line := wiredClient(t, "5511999990001", theLine)
	first, second := startRelay(t), startRelay(t)
	between(line, contact, first, second)
	between(contact, line, first, second)
	bundle := contact.client.Store
	line.identities[theContact.User] = preKeys(bundle.RegistrationID, bundle.IdentityKey, bundle.SignedPreKey)

	placed := line.place(t)
	lineHears := hears(placed)
	placed.Play(&tone{})
	received := contact.rings(t)
	contactHears := hears(received)
	received.Play(&tone{})
	if err := received.Answer(); err != nil {
		t.Fatalf("answer: %v", err)
	}
	for name, heard := range map[string]<-chan struct{}{"the line": lineHears, "the contact": contactHears} {
		select {
		case <-heard:
		case <-time.After(6 * testwait.Budget):
			t.Fatalf("%s heard nothing", name)
		}
	}
	if !first.sawToken("token-of-the-first") || first.sawToken("token-of-the-second") {
		t.Error("the first relay was not allocated with its own token")
	}
	if !second.sawToken("token-of-the-second") || second.sawToken("token-of-the-first") {
		t.Error("the relay named by xtoken_id was not allocated with its own token")
	}

	line.deliver(about(theContact, "preaccept", placed.ID(), theLine, nil))
	line.settled()
	var mutes []string
	for _, node := range line.calls(placed.ID()) {
		if node.Tag == "mute_v2" {
			mutes = append(mutes, node.AttrGetter().String("mute-state"))
		}
	}
	if !reflect.DeepEqual(mutes, []string{"0"}) {
		t.Errorf("the caller announced its microphone as %v, want open, once", mutes)
	}

	first.mu.Lock()
	first.swallows = true
	first.mu.Unlock()
	for name, heard := range map[string]<-chan struct{}{"the line": hears(placed), "the contact": hears(received)} {
		select {
		case <-heard:
		case <-time.After(6 * testwait.Budget):
			t.Fatalf("%s heard nothing once the first relay went quiet", name)
		}
	}

	if err := received.Hangup(); err != nil {
		t.Fatalf("hang up: %v", err)
	}
	line.endsWith(t, "")
}
