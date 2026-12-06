package whatsmeow

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"image/png"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/santhosh-tekuri/jsonschema/v6"
	wm "go.mau.fi/whatsmeow"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/proto/waAdv"
	waE2E "go.mau.fi/whatsmeow/proto/waE2E"
	waHistorySync "go.mau.fi/whatsmeow/proto/waHistorySync"
	waTypes "go.mau.fi/whatsmeow/types"
	waEvents "go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"

	"github.com/fazer-ai/whatsapp-connector/internal/engine"
	"github.com/fazer-ai/whatsapp-connector/internal/protocol"
	"github.com/fazer-ai/whatsapp-connector/internal/store"
	"github.com/fazer-ai/whatsapp-connector/internal/store/storetest"
	"github.com/fazer-ai/whatsapp-connector/internal/testwait"
)

func TestQRDataURLIsAnImageTheContractAccepts(t *testing.T) {
	t.Parallel()

	url, err := qrDataURL("2@abc,def,ghi")
	if err != nil {
		t.Fatalf("qrDataURL: %v", err)
	}

	const prefix = "data:image/png;base64,"
	if !strings.HasPrefix(url, prefix) {
		t.Fatalf("the pairing image does not carry the prefix the schema requires: %.40s", url)
	}
	raw, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(url, prefix))
	if err != nil {
		t.Fatalf("the pairing image is not base64: %v", err)
	}
	if _, err := png.Decode(bytes.NewReader(raw)); err != nil {
		t.Fatalf("the pairing image is not a png: %v", err)
	}
}

func TestConnectRefusesWhatItCannotDo(t *testing.T) {
	t.Parallel()

	for name, test := range map[string]struct {
		request engine.ConnectRequest
		code    protocol.ErrorCode
	}{
		"an unknown pairing mode": {
			request: engine.ConnectRequest{Pairing: "carrier-pigeon"},
			code:    protocol.ErrorInvalidPayload,
		},
		"code pairing with no number": {
			request: engine.ConnectRequest{Pairing: "code"},
			code:    protocol.ErrorInvalidPayload,
		},
		"resuming a session that never paired": {
			request: engine.ConnectRequest{Pairing: "resume"},
			code:    protocol.ErrorNotPaired,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			session, _ := newTestSession(t, "")

			err := session.Connect(t.Context(), test.request)
			var coded *protocol.Error
			if !errors.As(err, &coded) {
				t.Fatalf("Connect returned %v, want a protocol error", err)
			}
			if coded.Code != test.code {
				t.Fatalf("Connect answered %q, want %q", coded.Code, test.code)
			}
		})
	}
}

func TestExecuteAnswersTheSessionStatus(t *testing.T) {
	t.Parallel()
	session, _ := newTestSession(t, "")

	result, err := session.Execute(t.Context(), &protocol.Command{Type: protocol.CommandSessionStatus})
	if err != nil {
		t.Fatalf("session.status: %v", err)
	}
	// The RPC result is a `connection_state`, whose key is `connection`. The event that
	// reports the same change spells it `state`, and answering the RPC with the event's
	// shape leaves the caller without the one field the result requires.
	var status struct {
		Connection string `json:"connection"`
	}
	if err := json.Unmarshal(result, &status); err != nil {
		t.Fatalf("unmarshal the status: %v", err)
	}
	if status.Connection != "close" {
		t.Fatalf("an unconnected session reports %q, want close", status.Connection)
	}
}

// Every command type in the contract belongs to exactly one of the three lists below,
// and the test that reads them walks protocol.AllCommandTypes rather than a sample of
// it. The sample this replaced named five refusals and seven arrivals, and said nothing
// about the twenty-seven it left out: a command added to the contract could sit there
// unclassified, and a handler could be wired up, without either one reaching a test.
var (
	// Answered before a command ever reaches the engine, so Execute refuses them the
	// same way it refuses a command nobody implemented at all. That refusal is not what
	// a client sees. The session's own lifecycle takes the first four and the manager
	// takes the last two off the control stream, and both are covered where they live,
	// in internal/session and internal/app.
	commandsHandledAboveTheEngine = []protocol.CommandType{
		protocol.CommandSessionConnect,
		protocol.CommandSessionDisconnect,
		protocol.CommandSessionLogout,
		protocol.CommandSessionDelete,
		protocol.CommandSessionWake,
		protocol.CommandAdminPing,
	}

	// In the contract and implemented nowhere, so this is the refusal a client does see.
	// A refusal is the honest answer: acknowledging a command this build cannot carry
	// out would lose whatever it was asked to do and report success. A later milestone
	// moves a name from here to the list below, and having to move it by hand is the
	// point -- it is what makes the connector's reach something someone decided rather
	// than something that drifted.
	commandsNoHandlerCarriesOut = []protocol.CommandType{
		protocol.CommandSessionUpdate,
		protocol.CommandContactInfo,
	}

	// Reached now, which is a different thing from being carried out: an empty payload
	// names no message, so what comes back says the payload is wrong rather than that
	// the command is unknown. A client told `unsupported` stops asking, so the two
	// answers cannot be swapped, and the code each one answers with is spelled out here
	// so that a handler which stops being reached fails as loudly as one that is not
	// wired up at all. `session.status` is the one command an empty payload is complete
	// for, so it answers nothing. `group.list` takes no payload either, and what it
	// answers here is what any command that has to reach WhatsApp answers on a session
	// with no account -- which is the point: the payload was fine, the account is not
	// there.
	commandsExecuteCarriesOut = []struct {
		command     protocol.CommandType
		onNoPayload protocol.ErrorCode
	}{
		{protocol.CommandSessionStatus, ""},
		{protocol.CommandPairingRequestCode, protocol.ErrorInvalidPayload},
		{protocol.CommandPairingPasskeyResponse, protocol.ErrorInvalidPayload},
		{protocol.CommandPairingPasskeyConfirm, protocol.ErrorInvalidPayload},
		{protocol.CommandMessageSend, protocol.ErrorInvalidPayload},
		{protocol.CommandMessageEdit, protocol.ErrorInvalidPayload},
		{protocol.CommandMessageRevoke, protocol.ErrorInvalidPayload},
		{protocol.CommandMessageReact, protocol.ErrorInvalidPayload},
		{protocol.CommandMessageMarkRead, protocol.ErrorInvalidPayload},
		{protocol.CommandMessageDownloadMedia, protocol.ErrorInvalidPayload},
		{protocol.CommandHistoryRequest, protocol.ErrorInvalidPayload},
		{protocol.CommandPresenceSet, protocol.ErrorInvalidPayload},
		{protocol.CommandPresenceSubscribe, protocol.ErrorInvalidPayload},
		{protocol.CommandChatPresence, protocol.ErrorInvalidPayload},
		{protocol.CommandContactCheck, protocol.ErrorInvalidPayload},
		{protocol.CommandContactProfilePicture, protocol.ErrorInvalidPayload},
		{protocol.CommandContactResolve, protocol.ErrorInvalidPayload},
		{protocol.CommandMessageMarkUnread, protocol.ErrorInvalidPayload},
		{protocol.CommandGroupCreate, protocol.ErrorInvalidPayload},
		{protocol.CommandGroupList, protocol.ErrorNotPaired},
		{protocol.CommandGroupInfo, protocol.ErrorInvalidPayload},
		{protocol.CommandGroupParticipantsUpdate, protocol.ErrorInvalidPayload},
		{protocol.CommandGroupInviteGet, protocol.ErrorInvalidPayload},
		{protocol.CommandGroupJoinRequestsList, protocol.ErrorInvalidPayload},
		{protocol.CommandGroupJoinRequestsUpdate, protocol.ErrorInvalidPayload},
		{protocol.CommandGroupLeave, protocol.ErrorInvalidPayload},
		{protocol.CommandGroupPhotoSet, protocol.ErrorInvalidPayload},
		{protocol.CommandGroupNameSet, protocol.ErrorInvalidPayload},
		{protocol.CommandCallReject, protocol.ErrorInvalidPayload},
		{protocol.CommandGroupDescriptionSet, protocol.ErrorInvalidPayload},
		{protocol.CommandGroupSettingsSet, protocol.ErrorInvalidPayload},
	}

	// Carried out only by a session that carries calls: a deployment with a media port
	// and a connect that asked for `calls.answer`. Anywhere else the contract says they
	// are refused, so both halves are asserted: `unsupported` on a session without
	// calls, and reached, refusing the empty payload, on one with them.
	commandsCarriedOutWithCalls = []protocol.CommandType{
		protocol.CommandCallAccept,
		protocol.CommandCallStart,
		protocol.CommandCallTerminate,
	}
)

func TestEveryCommandInTheContractIsClassified(t *testing.T) {
	t.Parallel()

	// The lists first, before any of them is used to assert anything. A list that has
	// drifted from the contract would otherwise still pass its own half of the test
	// while quietly covering less than it reads as covering.
	classified := make(map[protocol.CommandType]string, len(protocol.AllCommandTypes))
	place := func(command protocol.CommandType, list string) {
		if where, already := classified[command]; already {
			t.Errorf("%s is on both %s and %s", command, where, list)
			return
		}
		classified[command] = list
	}
	for _, command := range commandsHandledAboveTheEngine {
		place(command, "commandsHandledAboveTheEngine")
	}
	for _, command := range commandsNoHandlerCarriesOut {
		place(command, "commandsNoHandlerCarriesOut")
	}
	for _, reached := range commandsExecuteCarriesOut {
		place(reached.command, "commandsExecuteCarriesOut")
	}
	for _, command := range commandsCarriedOutWithCalls {
		place(command, "commandsCarriedOutWithCalls")
	}
	for _, command := range protocol.AllCommandTypes {
		if _, ok := classified[command]; !ok {
			t.Errorf("%s is in the contract and on none of the lists: say whether this build carries it out", command)
		}
		delete(classified, command)
	}
	for command, list := range classified {
		t.Errorf("%s is on %s and is not a command type in the contract", command, list)
	}

	session, _ := newTestSession(t, "")
	refused := func(t *testing.T, command protocol.CommandType) {
		t.Helper()
		if _, err := session.Execute(t.Context(), &protocol.Command{Type: command}); !errors.Is(err, engine.ErrNotSupported) {
			t.Fatalf("answered %v, want ErrNotSupported", err)
		}
	}

	// A subtest each, rather than one loop: a command that answers the wrong thing
	// should not stop the thirty-eight after it from being asked at all, and a run that
	// stops at the first name says nothing about how far the drift goes.
	for _, command := range commandsHandledAboveTheEngine {
		t.Run(string(command), func(t *testing.T) { refused(t, command) })
	}
	for _, command := range commandsNoHandlerCarriesOut {
		t.Run(string(command), func(t *testing.T) { refused(t, command) })
	}

	for _, reached := range commandsExecuteCarriesOut {
		t.Run(string(reached.command), func(t *testing.T) {
			_, err := session.Execute(t.Context(), &protocol.Command{Type: reached.command, Payload: json.RawMessage(`{}`)})
			if errors.Is(err, engine.ErrNotSupported) {
				t.Fatalf("wired up and still answers ErrNotSupported")
			}
			if reached.onNoPayload == "" {
				if err != nil {
					t.Fatalf("takes an empty payload and answered %v", err)
				}
				return
			}
			assertCode(t, err, reached.onNoPayload)
		})
	}

	carrying := newCallSession(t)
	for _, command := range commandsCarriedOutWithCalls {
		t.Run(string(command)+" without calls", func(t *testing.T) { refused(t, command) })
		t.Run(string(command)+" with calls", func(t *testing.T) {
			_, err := carrying.Execute(t.Context(), &protocol.Command{Type: command, Payload: json.RawMessage(`{}`)})
			assertCode(t, err, protocol.ErrorInvalidPayload)
		})
	}
}

func TestStatusCarriesTheAddressOncePaired(t *testing.T) {
	t.Parallel()
	session, _ := newTestSession(t, "5511999990001")

	result, err := session.Execute(t.Context(), &protocol.Command{Type: protocol.CommandSessionStatus})
	if err != nil {
		t.Fatalf("session.status: %v", err)
	}
	var status map[string]any
	if err := json.Unmarshal(result, &status); err != nil {
		t.Fatalf("unmarshal the status: %v", err)
	}
	if status["phone_number"] != "5511999990001" {
		t.Fatalf("the status carries phone_number=%v", status["phone_number"])
	}
	if status["phone"] != nil {
		t.Fatalf("the status carries the event's key too: phone=%v", status["phone"])
	}
}

func TestHandleTranslatesWhatWhatsappReports(t *testing.T) {
	t.Parallel()

	for name, test := range map[string]struct {
		event any
		phone string
		want  protocol.EventType
		check func(t *testing.T, payload map[string]any)
	}{
		"a connection": {
			event: &waEvents.Connected{},
			want:  protocol.EventSessionState,
			check: func(t *testing.T, payload map[string]any) {
				// whatsmeow emits this once the socket is up and authenticated, which is
				// the whole of what open means.
				if payload["state"] != "open" {
					t.Fatalf("state=%v after a connection", payload["state"])
				}
			},
		},
		"a disconnection while paired": {
			event: &waEvents.Disconnected{},
			phone: "5511999990001",
			want:  protocol.EventSessionState,
			check: func(t *testing.T, payload map[string]any) {
				if payload["state"] != "reconnecting" {
					t.Fatalf("state=%v, want reconnecting", payload["state"])
				}
			},
		},
		// whatsmeow only reconnects a device it has an id for, so a drop before pairing
		// finishes ends that attempt. Calling it reconnecting leaves the dashboard
		// waiting on something nothing is going to do.
		"a disconnection before pairing finished": {
			event: &waEvents.Disconnected{},
			want:  protocol.EventSessionState,
			check: func(t *testing.T, payload map[string]any) {
				if payload["state"] != "close" {
					t.Fatalf("state=%v, want close", payload["state"])
				}
			},
		},
		"another device taking the stream": {
			event: &waEvents.StreamReplaced{},
			want:  protocol.EventSessionStreamReplaced,
		},
		"a temporary ban": {
			event: &waEvents.TemporaryBan{Code: waEvents.TempBanReason(101), Expire: time.Hour},
			want:  protocol.EventSessionTemporaryBan,
			check: func(t *testing.T, payload map[string]any) {
				ban, ok := payload["ban"].(map[string]any)
				if !ok {
					t.Fatalf("the ban is %T, want an object", payload["ban"])
				}
				if ban["kind"] != "temporary" {
					t.Fatalf("kind=%v, want temporary", ban["kind"])
				}
				if _, ok := ban["expires_at"].(float64); !ok {
					t.Fatalf("expires_at is %T, want a timestamp", ban["expires_at"])
				}
			},
		},
		"a build WhatsApp refuses": {
			event: &waEvents.ClientOutdated{},
			want:  protocol.EventSessionClientOutdated,
		},
		"a connect failure": {
			event: &waEvents.ConnectFailure{Reason: waEvents.ConnectFailureServiceUnavailable, Message: "later"},
			want:  protocol.EventSessionConnectFailure,
			check: func(t *testing.T, payload map[string]any) {
				if payload["reason"] == nil || payload["code"] == nil {
					t.Fatalf("the failure carries reason=%v code=%v", payload["reason"], payload["code"])
				}
			},
		},
		"a successful pairing": {
			event: &waEvents.PairSuccess{
				ID:       waTypes.JID{User: "5511999990001", Server: waTypes.DefaultUserServer},
				LID:      waTypes.JID{User: "192676662091991", Server: waTypes.HiddenUserServer},
				Platform: "android",
			},
			want: protocol.EventPairingSuccess,
			check: func(t *testing.T, payload map[string]any) {
				if payload["phone"] != "5511999990001" {
					t.Fatalf("phone=%v", payload["phone"])
				}
				if payload["lid"] != "192676662091991" {
					t.Fatalf("lid=%v", payload["lid"])
				}
			},
		},
		"a failed pairing": {
			event: &waEvents.PairError{Error: errors.New("pair-database: insert into whatsmeow_device failed")},
			want:  protocol.EventPairingError,
			check: func(t *testing.T, payload map[string]any) {
				if payload["reason"] != "pair_error" {
					t.Fatalf("reason=%v", payload["reason"])
				}
				// The library's own words carry SQL and internals that mean nothing to an
				// operator and have no business in a client's UI.
				message, _ := payload["message"].(string)
				if strings.Contains(message, "whatsmeow_device") || strings.Contains(message, "insert into") {
					t.Fatalf("the library's error text reached the wire: %q", message)
				}
				if message == "" {
					t.Fatal("the failure travelled without a message")
				}
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			session, _ := newTestSession(t, test.phone)

			session.handle(test.event)
			emission := next(t, session)
			if emission.Type != test.want {
				t.Fatalf("published %q, want %q", emission.Type, test.want)
			}
			if test.check != nil {
				test.check(t, decode(t, emission.Payload))
			}
		})
	}
}

// whatsmeow delivers a terminal pairing outcome to every handler, the QR channel's
// included, so publishing from both paths turns one outcome into two canonical events
// with two sequence numbers.
func TestTerminalPairingOutcomesArePublishedOnce(t *testing.T) {
	t.Parallel()

	for name, event := range map[string]any{
		"an outdated build": any(&waEvents.ClientOutdated{}),
		"a failed pairing":  any(&waEvents.PairError{Error: errors.New("no")}),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			session, _ := newTestSession(t, "")
			session.startPairing(t.Context(), func() {})

			session.handle(event)

			select {
			case emission := <-session.Events():
				t.Fatalf("the general handler published %q while a pairing was open", emission.Type)
			case <-time.After(200 * time.Millisecond):
			}
		})
	}
}

func TestBeingLoggedOutForgetsTheDevice(t *testing.T) {
	t.Parallel()
	session, container := newTestSession(t, "5511999990001")

	if _, bound, err := container.For(session.sid).JID(t.Context()); err != nil || !bound {
		t.Fatalf("the session is not bound to begin with (bound=%v, err=%v)", bound, err)
	}

	session.handle(&waEvents.LoggedOut{OnConnect: true})

	emission := next(t, session)
	if emission.Type != protocol.EventSessionLoggedOut {
		t.Fatalf("published %q, want %q", emission.Type, protocol.EventSessionLoggedOut)
	}
	if payload := decode(t, emission.Payload); payload["on_connect"] != true {
		t.Fatalf("on_connect=%v, want true", payload["on_connect"])
	}

	// Credentials WhatsApp has revoked are worse than none: a session that keeps them
	// looks resumable and fails every reconnect.
	if _, bound, err := container.For(session.sid).JID(t.Context()); err != nil || bound {
		t.Fatalf("the device survived a logout (bound=%v, err=%v)", bound, err)
	}

	// And the client behind it is a new one. whatsmeow marks the device deleted rather
	// than emptying it, so a session left on the old client answers every later call
	// with ErrDeviceDeleted, including the pairing a client does next.
	if phone, _ := session.identity(); phone != "" {
		t.Fatalf("the session still reports %q after being logged out", phone)
	}
	err := session.Connect(t.Context(), engine.ConnectRequest{Pairing: "resume"})
	var coded *protocol.Error
	if !errors.As(err, &coded) || coded.Code != protocol.ErrorNotPaired {
		t.Fatalf("resuming a logged-out session answered %v, want not_paired", err)
	}
}

func TestPairingChannelIsTranslated(t *testing.T) {
	t.Parallel()

	for name, test := range map[string]struct {
		item wm.QRChannelItem
		want protocol.EventType
	}{
		"a code":            {item: wm.QRChannelItem{Event: "code", Code: "2@a,b,c", Timeout: 20 * time.Second}, want: protocol.EventPairingQR},
		"nobody scanned it": {item: wm.QRChannelTimeout, want: protocol.EventPairingError},
		"an outdated build": {item: wm.QRChannelClientOutdated, want: protocol.EventSessionClientOutdated},
		"an error": {
			item: wm.QRChannelItem{Event: "error", Error: errors.New("no")},
			want: protocol.EventPairingError,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			session, _ := newTestSession(t, "")
			run := session.startPairing(t.Context(), func() {})

			session.publishPairing(run, test.item, true)
			if emission := next(t, session); emission.Type != test.want {
				t.Fatalf("published %q, want %q", emission.Type, test.want)
			}
		})
	}
}

func TestCodePairingDoesNotPublishImages(t *testing.T) {
	t.Parallel()
	session, _ := newTestSession(t, "")
	run := session.startPairing(t.Context(), func() {})

	// An operator who asked for a code is not looking at an image, and publishing both
	// would offer the dashboard two ways to pair one session.
	session.publishPairing(run, wm.QRChannelItem{Event: "code", Code: "2@a,b,c"}, false)
	session.publishPairing(run, wm.QRChannelTimeout, false)

	if emission := next(t, session); emission.Type != protocol.EventPairingError {
		t.Fatalf("published %q first, want the timeout alone", emission.Type)
	}
}

func TestCloseEndsTheEventChannelAndIsSafeTwice(t *testing.T) {
	t.Parallel()
	session, _ := newTestSession(t, "")

	if err := session.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, open := <-session.Events(); open {
		t.Fatal("Events is still open after Close")
	}
	if err := session.Close(); err != nil {
		t.Fatalf("the second Close: %v", err)
	}
	if !session.Closed() {
		t.Fatal("Closed reports false after Close")
	}
}

func TestEngineKeepsOneSessionPerAccount(t *testing.T) {
	t.Parallel()
	container := openStore(t)
	waEngine := mustEngine(t, container, Options{DeviceName: "fazer.ai test"}, zerolog.Nop())
	t.Cleanup(func() {
		if err := waEngine.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})

	first, err := waEngine.Open(t.Context(), "sid-1")
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	again, err := waEngine.Open(t.Context(), "sid-1")
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if first != again {
		t.Fatal("a second Open built a second client on one account's credentials")
	}

	// A closed session holds a socket that cannot be reopened, so the next Open has to
	// build a new one rather than hand back one that will never connect.
	if err := first.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	replacement, err := waEngine.Open(t.Context(), "sid-1")
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if replacement == first {
		t.Fatal("Open handed back a closed session")
	}
}

// newTestSession builds a session on a real device store and no socket. A phone number
// makes it a paired one.
// mustEngine builds an engine and fails the test rather than the run when it cannot.
// The only refusal it has is a misconfiguration, which no test here is arranging.
//
//nolint:gocritic // zerolog.Logger is designed to be copied; every With() returns one by value
func mustEngine(t *testing.T, container *store.Container, opts Options, log zerolog.Logger) *Engine {
	t.Helper()

	waEngine, err := New(container, opts, log)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return waEngine
}

func newTestSession(t *testing.T, phone string) (*Session, *store.Container) {
	t.Helper()

	container := openStore(t)
	sid := "sid-" + t.Name()
	// One handle for the whole session, the way Open makes one: every For is a fence of
	// its own, so a second handle here would fence a device the session is not using.
	scoped := container.For(sid)
	device, err := scoped.Device(t.Context())
	if err != nil {
		t.Fatalf("Device: %v", err)
	}
	if phone != "" {
		// A companion device JID, the way WhatsApp issues one.
		jid, err := waTypes.ParseJID(phone + ":12@" + waTypes.DefaultUserServer)
		if err != nil {
			t.Fatalf("ParseJID: %v", err)
		}
		device.ID = &jid
		device.Account = &waAdv.ADVSignedDeviceIdentity{
			Details:             make([]byte, 32),
			AccountSignature:    make([]byte, 64),
			AccountSignatureKey: make([]byte, 32),
			DeviceSignature:     make([]byte, 64),
		}
		// Saved through the device rather than through the container behind it: the save
		// is what installs whatsmeow's own stores, and only the fenced container puts the
		// fence back over them.
		if err := device.Save(t.Context()); err != nil {
			t.Fatalf("Save: %v", err)
		}
		if err := scoped.Bind(t.Context(), jid); err != nil {
			t.Fatalf("Bind: %v", err)
		}
	}

	session := newSession(t.Context(), sid, wm.NewClient(device, nil), scoped, MediaOptions{}, nil, zerolog.Nop(), newLibraryLogger(zerolog.Nop(), sid))
	t.Cleanup(func() { _ = session.Close() })
	return session, container
}

func openStore(t *testing.T) *store.Container {
	t.Helper()

	container, err := store.Open(t.Context(), storetest.New(t).URL, store.AlwaysOwned, zerolog.Nop())
	if err != nil {
		t.Fatalf("Open the store: %v", err)
	}
	t.Cleanup(func() {
		if err := container.Close(); err != nil {
			t.Errorf("Close the store: %v", err)
		}
	})
	return container
}

// next reads the emission the session just published, or fails rather than hanging. The
// bound only ever runs out on a test that is failing, so it is set for a machine that
// stalled this package for seconds under a loaded make check, not for an idle one (#258).
func next(t *testing.T, session *Session) *engine.Emission {
	t.Helper()

	select {
	case emission, ok := <-session.Events():
		if !ok {
			t.Fatal("the session published nothing and closed")
		}
		return &emission
	case <-time.After(15 * time.Second):
		t.Fatal("the session published nothing")
		return nil
	}
}

func decode(t *testing.T, payload json.RawMessage) map[string]any {
	t.Helper()

	var decoded map[string]any
	if err := json.Unmarshal(payload, &decoded); err != nil {
		t.Fatalf("unmarshal the payload: %v", err)
	}
	return decoded
}

// whatsmeow debug-logs the material this connector must never write down: its pairing
// channel logs every raw QR code, and its client logs the nodes it sends and receives.
// The process redactor masks phone-shaped tokens and nothing else, so a deployment set
// to debug for an unrelated reason would ship pairing credentials to wherever its logs
// go.
func TestTheLibraryLoggerDropsItsDebugOutput(t *testing.T) {
	t.Parallel()

	var written bytes.Buffer
	logger := newLibraryLogger(zerolog.New(&written).Level(zerolog.DebugLevel), "sid-1")

	logger.Debugf("Emitting QR code %s", "2@secret,pairing,code")
	logger.Sub("qrchannel").Debugf("Sending node %s", "<iq to=s.whatsapp.net>")
	// Info is where the library announces an authentication and a pairing, by JID.
	logger.Infof("Successfully paired %s", "5511999990001:12@s.whatsapp.net")
	if written.Len() != 0 {
		t.Fatalf("the library logger wrote what it was not meant to: %s", written.String())
	}

	// What an operator needs when a session will not connect still gets through, minus
	// the payload the library carries along with it.
	logger.Warnf("Failed to send node %s", "0aQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=")
	out := written.String()
	if !strings.Contains(out, "Failed to send node") {
		t.Fatalf("the library logger dropped a warning: %s", out)
	}
	if strings.Contains(out, "0aQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=") {
		t.Fatalf("the library logger wrote the payload out: %s", out)
	}
	if !strings.Contains(out, "[redacted]") {
		t.Fatalf("the payload was dropped rather than masked: %s", out)
	}
}

// whatsmeow sets its logged-in flag on authentication and clears it only on a stream
// error, so it stays true through a Disconnect. A session that trusted it would report
// a disconnected account as open and short-circuit every reconnect.
func TestADisconnectedSessionDoesNotReportItselfOpen(t *testing.T) {
	t.Parallel()
	session, _ := newTestSession(t, "5511999990001")

	session.handle(&waEvents.Connected{})
	if emission := next(t, session); emission.Type != protocol.EventSessionState {
		t.Fatalf("published %q on connecting", emission.Type)
	}
	if state := session.state(); state != "open" {
		t.Fatalf("a connected session reports %q", state)
	}

	if err := session.Disconnect(t.Context()); err != nil {
		t.Fatalf("Disconnect: %v", err)
	}
	if state := session.state(); state != "close" {
		t.Fatalf("a disconnected session reports %q, want close", state)
	}
}

// An item rendered after the operator gave up on that attempt lands after the state
// that replaced it, which is how a dashboard ends up showing an expired code over a
// live pairing.
func TestACancelledPairingRunPublishesNothingMore(t *testing.T) {
	t.Parallel()
	session, _ := newTestSession(t, "")

	run := session.startPairing(t.Context(), func() {})
	session.cancelPairing()

	session.publishPairing(run, wm.QRChannelItem{Event: "code", Code: "2@a,b,c"}, true)

	select {
	case emission := <-session.Events():
		t.Fatalf("a cancelled run published %q", emission.Type)
	case <-time.After(200 * time.Millisecond):
	}
}

// whatsmeow suppresses the ordinary Disconnected when another client takes the stream,
// so nothing else would bring the connection down and the session would go on
// reporting itself open over a stream somebody else now holds.
func TestAReplacedStreamStopsReportingOpen(t *testing.T) {
	t.Parallel()
	session, _ := newTestSession(t, "5511999990001")

	session.handle(&waEvents.Connected{})
	next(t, session)
	if state := session.state(); state != "open" {
		t.Fatalf("a connected session reports %q", state)
	}

	session.handle(&waEvents.StreamReplaced{})
	if emission := next(t, session); emission.Type != protocol.EventSessionStreamReplaced {
		t.Fatalf("published %q, want %q", emission.Type, protocol.EventSessionStreamReplaced)
	}
	if state := session.state(); state != "close" {
		t.Fatalf("a replaced stream still reports %q", state)
	}
}

// The dial returns as soon as the socket is up and the pairing conversation runs on
// from there, so a session in the middle of one is connecting. Calling it closed has
// the reply to session.connect overwrite the `connecting` it just published, while the
// operator is looking at a code.
func TestAPairingSessionReportsConnecting(t *testing.T) {
	t.Parallel()
	session, _ := newTestSession(t, "")

	if state := session.state(); state != "close" {
		t.Fatalf("an idle session reports %q", state)
	}
	session.startPairing(t.Context(), func() {})
	if state := session.state(); state != "connecting" {
		t.Fatalf("a session mid-pairing reports %q, want connecting", state)
	}
}

// An acknowledged message nobody published is a message that is gone. Refusing the ack
// when the publish fails is what leaves it on the phone, which is the invariant: losing
// an event costs a redelivery, never a message.
func TestAnEventThisSessionPublishedNothingForIsNotAcknowledged(t *testing.T) {
	t.Parallel()
	session, _ := newTestSession(t, "5511999990001")

	acknowledged := make(chan bool, 1)
	go func() { acknowledged <- session.handle(textMessage("3EB0LOST", "bom dia")) }()
	next(t, session).Settle(errors.New("redis is gone"))
	if <-acknowledged {
		t.Fatal("the session let WhatsApp mark a message it published nothing for delivered")
	}

	// Everything it does handle is acknowledged as usual.
	if !session.handle(&waEvents.Connected{}) {
		t.Fatal("the session refused an event it publishes")
	}
}

// whatsmeow retries a paired socket on its own, outside this session's dial. A status
// answered from the dial alone would say `close` while the event stream says
// reconnecting, and a resume would start a second dial alongside the retry.
func TestAReconnectingSessionSaysSo(t *testing.T) {
	t.Parallel()
	session, _ := newTestSession(t, "5511999990001")

	session.handle(&waEvents.Connected{})
	next(t, session)

	session.handle(&waEvents.Disconnected{})
	if emission := next(t, session); emission.Type != protocol.EventSessionState {
		t.Fatalf("published %q on a drop", emission.Type)
	}
	if state := session.state(); state != "reconnecting" {
		t.Fatalf("a dropped paired session reports %q, want reconnecting", state)
	}

	session.handle(&waEvents.Connected{})
	next(t, session)
	if state := session.state(); state != "open" {
		t.Fatalf("a recovered session reports %q", state)
	}
}

// whatsmeow stops retrying once the connection ends for a reason retrying cannot fix.
// A session left holding the retry flag reports itself reconnecting forever.
func TestATerminalOutcomeEndsTheReconnect(t *testing.T) {
	t.Parallel()

	for name, event := range map[string]any{
		"a temporary ban":            any(&waEvents.TemporaryBan{Expire: time.Hour}),
		"a connect failure":          any(&waEvents.ConnectFailure{Reason: waEvents.ConnectFailureServiceUnavailable}),
		"another device taking over": any(&waEvents.StreamReplaced{}),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			session, _ := newTestSession(t, "5511999990001")

			session.handle(&waEvents.Connected{})
			next(t, session)
			session.handle(&waEvents.Disconnected{})
			next(t, session)
			if state := session.state(); state != "reconnecting" {
				t.Fatalf("a dropped session reports %q", state)
			}

			session.handle(event)
			next(t, session)
			if state := session.state(); state != "close" {
				t.Fatalf("%s left the session reporting %q", name, state)
			}
		})
	}
}

// whatsmeow's auto-reconnect can already be past its wait when a disconnect lands, and
// it then opens a socket nobody asked for, after the command has answered `close`.
func TestASocketThatComesBackAfterADisconnectIsClosedAgain(t *testing.T) {
	t.Parallel()
	session, _ := newTestSession(t, "5511999990001")

	session.handle(&waEvents.Connected{})
	next(t, session)
	if err := session.Disconnect(t.Context()); err != nil {
		t.Fatalf("Disconnect: %v", err)
	}
	if emission := next(t, session); emission.Type != protocol.EventSessionState {
		t.Fatalf("published %q on a disconnect", emission.Type)
	}

	// The reconnect that was already in flight.
	session.handle(&waEvents.Connected{})

	select {
	case emission := <-session.Events():
		t.Fatalf("an uninvited socket published %q as if the operator had asked", emission.Type)
	case <-time.After(200 * time.Millisecond):
	}
	if state := session.state(); state != "close" {
		t.Fatalf("the session reports %q after a disconnect it performed", state)
	}

	// A connect the operator did ask for clears the mark, so the next connection counts.
	_ = session.Connect(t.Context(), engine.ConnectRequest{Pairing: "resume"})
	session.handle(&waEvents.Connected{})
	if emission := next(t, session); emission.Type != protocol.EventSessionState {
		t.Fatalf("published %q on a connection the operator asked for", emission.Type)
	}
}

// A reconnect already under way is not a reason to start a second one: dialling
// alongside whatsmeow's retry loses the race about half the time and answers the caller
// with ErrAlreadyConnected for a socket that was recovering perfectly well.
func TestResumeLeavesAReconnectAlone(t *testing.T) {
	t.Parallel()
	session, _ := newTestSession(t, "5511999990001")

	session.handle(&waEvents.Connected{})
	next(t, session)
	session.handle(&waEvents.Disconnected{})
	next(t, session)

	if err := session.Connect(t.Context(), engine.ConnectRequest{Pairing: "resume"}); err != nil {
		t.Fatalf("resuming a reconnecting session: %v", err)
	}
	select {
	case emission := <-session.Events():
		t.Fatalf("a resume during a reconnect published %q", emission.Type)
	case <-time.After(200 * time.Millisecond):
	}
}

// A logout that never left the machine has not revoked anything. whatsmeow answers
// ErrNotConnected before it sends the unlink request, and the device is then exactly as
// good as it was: still paired, still resumable, and still listed on the operator's
// phone. Treating that as "WhatsApp may have accepted it" costs them a fresh pairing
// for a logout that visibly failed, and leaves the device they asked to remove linked.
func TestALogoutThatNeverReachedWhatsappKeepsTheCredentials(t *testing.T) {
	t.Parallel()

	session, container := newTestSession(t, "5511999990001")

	// Not connected, which is where a logout arrives when the socket is already down.
	err := session.Logout(t.Context())
	if err == nil {
		t.Fatal("a logout on a disconnected client reported success")
	}
	if !errors.Is(err, wm.ErrNotConnected) {
		t.Fatalf("Logout failed with %v, want ErrNotConnected", err)
	}

	if session.isStale() {
		t.Fatal("the session was marked stale, so the next connect would delete credentials that still resume")
	}
	if _, bound, err := container.For(session.sid).JID(t.Context()); err != nil || !bound {
		t.Fatalf("the pairing was forgotten anyway (bound=%v, err=%v)", bound, err)
	}
}

// The same situation as the logout above, against the real store, with the opposite
// answer -- which is the whole of why Delete exists as its own call.
//
// A logout that never reached WhatsApp keeps credentials that still resume, because the
// operator is still running the account and a failed unlink must not cost them a fresh
// pairing. A delete is sent by a client that has already destroyed the inbox, so there
// is nobody left to pair again: credentials kept there are a device linked on somebody's
// phone with nothing on this side that answers for it, and no later command can remove
// it, because the credentials that would sign the unlink are these.
func TestADeleteThatNeverReachedWhatsappForgetsTheCredentialsAnyway(t *testing.T) {
	t.Parallel()

	session, container := newTestSession(t, "5511999990002")

	// Paired, and the socket is down -- exactly where the logout above keeps everything.
	if _, bound, err := container.For(session.sid).JID(t.Context()); err != nil || !bound {
		t.Fatalf("the account under test was not paired to begin with (bound=%v, err=%v)", bound, err)
	}

	if err := session.Delete(t.Context()); err != nil {
		t.Fatalf("a delete whose unlink was refused answered failure (%v); the teardown finished, and a client that republishes on failure would retry an unlink that can never succeed again", err)
	}

	if _, bound, err := container.For(session.sid).JID(t.Context()); err != nil || bound {
		t.Fatalf("a delete kept the pairing after the unlink was refused (bound=%v, err=%v); the session goes on being adopted for an inbox that no longer exists", bound, err)
	}

	// And it says so the way every other giving-up does, or the account stays owned by an
	// instance with nothing left to try: the lease goes back on the strength of this mark.
	emission := next(t, session)
	if emission.Type != protocol.EventSessionLoggedOut {
		t.Fatalf("a delete published %q, want %q", emission.Type, protocol.EventSessionLoggedOut)
	}
	if !emission.Retires || emission.Attempt == 0 || emission.Attempt != session.Finished() {
		t.Fatalf("the event ending a deleted session was not marked as its last (retires=%v, attempt=%d, finished=%d); the lease would be held for an account that no longer exists",
			emission.Retires, emission.Attempt, session.Finished())
	}
}

// A client that puts a runtime ceiling on a teardown is saying how long to wait on
// WhatsApp, and the ordinary shape of a teardown is an unlink that spends the whole of
// it: the socket is usually already down by the time a client gives up on an account.
// What is left after the unlink is local bookkeeping, and on the same budget it does not
// run at all -- the credentials stay in the store over a device WhatsApp has revoked, the
// session goes on being adopted and resumed on them, and the client is answered with a
// failure whose remote half can never succeed again however many times it retries.
func TestTheLocalHalfOfATeardownOutlivesTheCeilingTheUnlinkSpent(t *testing.T) {
	t.Parallel()

	for name, tearDown := range map[string]func(*Session, context.Context) error{
		"logout": (*Session).Logout,
		"delete": (*Session).Delete,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			session, container := newTestSession(t, "5511999990001")
			spent, spend := context.WithCancel(t.Context())
			session.logout = func(context.Context, *wm.Client) error {
				// WhatsApp accepted it, and waiting for that answer is what used the
				// budget up. Every line after this one is on a context that is over.
				spend()
				return nil
			}

			if err := tearDown(session, spent); err != nil {
				t.Fatalf("a teardown whose ceiling ran out during the unlink answered failure: %v", err)
			}
			if _, bound, err := container.For(session.sid).JID(t.Context()); err != nil || bound {
				t.Fatalf("the credentials survived the teardown (bound=%v, err=%v); the account WhatsApp revoked goes on being resumed on them", bound, err)
			}
			if session.isStale() {
				t.Fatal("the session was marked stale, so the cleanup did not run and the next connect has to repeat it")
			}
		})
	}
}

// And the bound on that cleanup is what keeps the cure from being worse than the disease.
// The command's ceiling no longer ends it, so a store that stopped answering would hold a
// teardown open for as long as the process runs, with the lease held and the client
// waiting on a reply that never comes.
func TestATeardownGivesUpOnAStoreThatStoppedAnswering(t *testing.T) {
	t.Parallel()

	session, container := newTestSession(t, "5511999990001")
	session.storeLimit = 100 * time.Millisecond
	session.logout = func(context.Context, *wm.Client) error { return nil }

	// The store keeps one connection, so holding it is what makes every query after it
	// wait: a database that stalls rather than one that answers with an error.
	held, err := container.DB().Conn(t.Context())
	if err != nil {
		t.Fatalf("take the store's connection: %v", err)
	}
	t.Cleanup(func() { _ = held.Close() })

	before := time.Now()
	// What the teardown answered is not the subject, and it cannot be: holding the one
	// connection stalls SQLite, while a pool hands the cleanup another one and the logout
	// simply goes through. Either answer is fine. What is pinned here is that the call
	// comes back at all, which on the stalling store only the bound can deliver.
	_ = session.Logout(t.Context())
	if spent := time.Since(before); spent > 20*session.storeLimit {
		t.Fatalf("the teardown took %s to give up, on a store bound of %s", spent, session.storeLimit)
	}
}

// whatsmeow hands `Disconnected` to a goroutine of its own and dispatches the `Connected`
// its reconnect produces synchronously, on the handler's own path, so a reconnect that
// authenticates before the drop is handled applies the two arms in the wrong order: the
// drop writes `reconnecting` over a socket that is up. Nothing arrives afterwards to put
// that right -- the replacement is healthy and produces nothing further -- so the session
// stays wedged and `readyToSend` refuses every command until somebody reconnects it by
// hand.
//
// Driven at the seam, because nothing outside the process can force the inversion: the
// starvation it needs is the scheduler's to decide, and repeating a drop until it fails to
// happen proves nothing. What is handed in is the drop dated from before the connection
// that overtook it, which is what whatsmeow's own dispatch produced.
func TestADropIsNotAppliedOverTheSocketThatOvertookIt(t *testing.T) {
	t.Parallel()

	connected := time.Now()
	for name, test := range map[string]struct {
		dispatched time.Time
		want       string
		published  bool
	}{
		// The socket that is up is the one that dropped, which is every ordinary drop.
		"the drop is about the connection the session is on": {
			dispatched: connected.Add(time.Minute), want: "reconnecting", published: true,
		},
		// Dispatched before the connection announced itself, so what it describes is the
		// socket that one replaced.
		"the reconnect got in front of the drop": {
			dispatched: connected.Add(-time.Minute), want: "open",
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			session, _ := newTestSession(t, "5511999990001")
			clock := connected
			session.wallClock = func() time.Time { return clock }
			// So the drop reads as one whatsmeow will redial. The same arm answers an
			// unpaired session with `close`, for a reason that is not this one.
			session.relearn(session.current())
			dialedAndConnected(session)

			clock = test.dispatched
			session.handle(&waEvents.Disconnected{})

			if state := session.state(); state != test.want {
				t.Fatalf("the session reports %q after the drop, want %q", state, test.want)
			}
			// And the stream has to agree with the state, or the client acts on one while
			// `session.status` answers the other.
			if test.published {
				if emission := next(t, session); emission.Type != protocol.EventSessionState {
					t.Fatalf("the drop published %q, want the session state", emission.Type)
				}
				return
			}
			select {
			case emission := <-session.Events():
				t.Fatalf("a drop about a socket that was already replaced published %q", emission.Type)
			case <-time.After(200 * time.Millisecond):
			}
		})
	}
}

// The other half of the same rule: a failure the server answered with means the unlink
// may well have been carried out, and a session that kept its credentials would report
// itself open over a device WhatsApp has already thrown away.
func TestOnlyAPreSendFailureCountsAsHavingSentNothing(t *testing.T) {
	t.Parallel()

	for name, test := range map[string]struct {
		err  error
		want bool
	}{
		"the socket was down":        {err: wm.ErrNotConnected, want: true},
		"there was no device at all": {err: fmt.Errorf("wrapped: %w", wm.ErrNotLoggedIn), want: true},
		"the client was nil":         {err: wm.ErrClientIsNil, want: true},
		"the server refused it":      {err: errors.New("error sending logout request: server said no"), want: false},
		"the store could not be emptied": {
			err: fmt.Errorf("error deleting data from store: %w", errors.New("disk full")), want: false,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			if got := sentNothing(test.err); got != test.want {
				t.Fatalf("sentNothing(%v) = %v, want %v", test.err, got, test.want)
			}
		})
	}
}

// whatsmeow calls its handlers under a lock that RemoveEventHandler also waits for, so
// a handler blocked inside emit can only be released by the channel Close closes.
// Removing the handler first would have the two wait on each other, with the socket
// still open and the lease already gone, which is the one thing the teardown exists to
// prevent.
//
// The library half of that cannot be driven from a test: nothing outside whatsmeow can
// make it dispatch an event. So the removal is a field, and this stands in for the
// library by refusing to return until the publisher it is standing in front of has been
// released. A Close that removes before it closes never gets past it.
func TestCloseReleasesABlockedHandlerBeforeWaitingOnIt(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "")

	// Nothing reads Events, so the forwarder parks on its first send and the inbox
	// fills behind it, leaving a publisher blocked exactly where a whatsmeow callback
	// would be.
	blocked := make(chan struct{})
	go func() {
		defer close(blocked)
		for range inboxDepth + 8 {
			session.emit(protocol.EventSessionState, map[string]any{"state": "open"})
		}
	}()
	waitForBlockedInbox(t, session)

	session.detach = func(*wm.Client, uint32) {
		// What RemoveEventHandler does: wait for the in-flight handler to return.
		select {
		case <-blocked:
		case <-time.After(5 * time.Second):
			t.Error("the handler was still blocked when Close came to remove it")
		}
	}

	closed := make(chan error, 1)
	go func() { closed <- session.Close() }()

	select {
	case err := <-closed:
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Close did not return with a publisher blocked on a full inbox")
	}
}

// Close disconnects the socket before it removes its handler: meowcaller writes from inside
// its own handler with a context nothing here can cancel, RemoveEventHandler waits for it,
// and only a closed socket ends a write that stalled. This stands in for the library the
// same way the test above does.
func TestCloseDisconnectsBeforeWaitingOnHandlers(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "")
	disconnected := make(chan struct{})
	session.closeSocket = func(*wm.Client) { close(disconnected) }
	session.detach = func(*wm.Client, uint32) {
		select {
		case <-disconnected:
		case <-time.After(5 * time.Second):
			t.Error("Close waited on the handlers with the socket still open")
		}
	}
	if err := session.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// waitForBlockedInbox waits until the session cannot take another emission without
// blocking, which is the state the test above needs before it starts.
func waitForBlockedInbox(t *testing.T, session *Session) {
	t.Helper()

	deadline := time.Now().Add(testwait.Budget)
	for time.Now().Before(deadline) {
		if len(session.inbox) == inboxDepth {
			return
		}
		time.Sleep(testwait.Poll)
	}
	t.Fatal("the inbox never filled")
}

// hungUp is what rejects a Connected event whatsmeow had already queued when a manual
// disconnect completed, and a manual disconnect is followed by no Disconnected event to
// undo it. A connect request that is refused before it does anything must therefore
// leave the guard standing: dropping it would let that stale event report a session
// that is down as open, permanently, with nothing arriving later to correct it.
func TestARefusedConnectLeavesTheDisconnectGuardStanding(t *testing.T) {
	t.Parallel()

	for name, request := range map[string]engine.ConnectRequest{
		"a pairing mode nobody knows": {Pairing: "telepathy"},
		"a proxy nobody can dial": {
			Pairing: "resume", Proxy: &engine.ProxyRequest{URL: "ftp://127.0.0.1:21"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			session, _ := newTestSession(t, "5511999990001")
			if err := session.Disconnect(t.Context()); err != nil {
				t.Fatalf("Disconnect: %v", err)
			}
			if !session.disconnected() {
				t.Fatal("the guard was not raised by the disconnect")
			}

			if err := session.Connect(t.Context(), request); err == nil {
				t.Fatal("the request was accepted")
			}
			if !session.disconnected() {
				t.Fatal("a refused connect dropped the guard, so a queued Connected event can still report this session open")
			}
		})
	}
}

// disconnected reports whether the manual-disconnect guard is still standing.
func (s *Session) disconnected() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.hungUp
}

// whatsmeow holds its socket lock for the length of a dial and Disconnect waits for the
// same lock, so a disconnect arriving mid-handshake outlives its deadline. The command
// is answered as failed and the socket goes down a moment later regardless: a session
// that recorded nothing would go on reporting itself open over a connection that no
// longer exists, with no close event to correct it.
func TestADisconnectThatOutlivesItsDeadlineIsStillRecorded(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	session.setConnected(true)

	holding := make(chan struct{})
	session.disconnect = func(*wm.Client) { <-holding }

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := session.Disconnect(ctx); err == nil {
		t.Fatal("a disconnect that could not close the socket reported success")
	}
	if state := session.state(); state != "open" {
		t.Fatalf("state = %q before the socket actually closed, want open", state)
	}

	// And now the socket does close, long after the caller gave up.
	close(holding)

	emission := next(t, session)
	if emission.Type != protocol.EventSessionState {
		t.Fatalf("published %q, want a session state", emission.Type)
	}
	var body struct {
		State  string `json:"state"`
		Reason string `json:"reason"`
	}
	if err := json.Unmarshal(emission.Payload, &body); err != nil {
		t.Fatalf("unmarshal the state: %v", err)
	}
	if body.State != "close" || body.Reason != "disconnect_requested" {
		t.Fatalf("published %+v, want close/disconnect_requested", body)
	}
	if !session.disconnected() {
		t.Fatal("the guard against a queued Connected event was never raised")
	}
}

// A dial the caller stopped waiting for still has to say how it ended, or the client
// sits on the `connecting` published just before it for as long as the session lasts.
func TestADetachedDialReportsOnlyWhatIsWorthReporting(t *testing.T) {
	t.Parallel()

	t.Run("a failure is reported", func(t *testing.T) {
		t.Parallel()
		session, _ := newTestSession(t, "5511999990001")

		reported := make(chan error, 1)
		dialed := make(chan error, 1)
		dialed <- errors.New("the server hung up")
		session.awaitDetachedDial(dialed, func(err error) { reported <- err })

		select {
		case err := <-reported:
			if err == nil {
				t.Fatal("reported a nil failure")
			}
		default:
			t.Fatal("a dial that failed after its command gave up reported nothing")
		}
	})

	t.Run("a success needs nobody", func(t *testing.T) {
		t.Parallel()
		session, _ := newTestSession(t, "5511999990001")

		dialed := make(chan error, 1)
		dialed <- nil
		session.awaitDetachedDial(dialed, func(error) {
			t.Error("a connect that succeeded was reported as a failure; whatsmeow announces it itself")
		})
	})

	t.Run("the session ending is not a failure", func(t *testing.T) {
		t.Parallel()
		session, _ := newTestSession(t, "5511999990001")
		session.cancel()

		dialed := make(chan error, 1)
		dialed <- context.Canceled
		session.awaitDetachedDial(dialed, func(error) {
			t.Error("a dial interrupted by the session ending was published as a connect failure")
		})
	})
}

// whatsmeow dispatches from whichever goroutine produced the event, so a Disconnected
// and the Connected that follows it can be handled at the same time. Which of the two
// lands last is the library's to decide and not knowable here; what must not happen is
// the two crossing, so that `session.status` says one thing while the last event on the
// stream says the other and nothing ever reconciles them.
func TestConcurrentSocketEventsLeaveStateAndStreamAgreeing(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")

	// Read as they arrive, or the inbox fills and the emits stop being the thing under
	// test.
	last := make(chan string, 512)
	go func() {
		for emission := range session.Events() {
			if emission.Type != protocol.EventSessionState {
				continue
			}
			var body struct {
				State string `json:"state"`
			}
			if err := json.Unmarshal(emission.Payload, &body); err != nil {
				return
			}
			last <- body.State
		}
	}()

	const pairs = 64
	var wg sync.WaitGroup
	for range pairs {
		wg.Add(2)
		go func() { defer wg.Done(); session.handle(&waEvents.Connected{}) }()
		go func() { defer wg.Done(); session.handle(&waEvents.Disconnected{}) }()
	}
	wg.Wait()

	// Everything published has to be read before the comparison: the forwarder is still
	// delivering when the last handler returns, and a test that stopped at whatever had
	// arrived would be comparing against the wrong event.
	//
	// Drained until it goes quiet rather than counted out. Not every handler publishes:
	// a drop dispatched before the connection that overtook it is now ignored without a
	// word, which is what keeps `reconnecting` off a socket that is up, so the number of
	// events this produces depends on how the scheduler interleaved the pairs.
	var reported string
	seen := 0
	for draining := true; draining; {
		select {
		case reported = <-last:
			seen++
		case <-time.After(time.Second):
			draining = false
		}
	}
	if seen == 0 {
		t.Fatal("none of the handlers published a state at all")
	}
	if state := session.state(); state != reported {
		t.Fatalf("session.status says %q while the last event said %q", state, reported)
	}
}

// ConnectContext returns once the socket is up, and the handshake that authenticates
// the session runs on from there. A dial that clears its own flag on the way out leaves
// a window where nothing is dialing, nothing is connected, and the state machine falls
// through to `close` — which is what `session.connect` carries back as its reply for a
// resume that is going perfectly well.
func TestASocketThatIsUpButNotYetAuthenticatedStillReadsAsConnecting(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")

	session.setDialing(true)
	if state := session.state(); state != "connecting" {
		t.Fatalf("state = %q while dialling, want connecting", state)
	}

	// whatsmeow announcing the authenticated session is what ends the dial.
	session.handle(&waEvents.Connected{})
	if state := session.state(); state != "open" {
		t.Fatalf("state = %q after Connected, want open", state)
	}

	// And a connection that goes down ends it too, or a session that never came back
	// would report itself connecting for as long as it lived.
	session.setDialing(true)
	session.offline()
	if state := session.state(); state != "close" {
		t.Fatalf("state = %q after the connection was given up on, want close", state)
	}
}

// whatsmeow closes the socket when a pairing runs out of codes and publishes no
// Disconnected for a device that never paired, so nothing else takes the connection
// state down. The dial flag would stand and `session.status` would answer `connecting`
// for a pairing that ended minutes ago, which is a dashboard spinning on nothing.
func TestAPairingThatEndedTakesTheConnectionWithIt(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "")
	session.setDialing(true)
	if state := session.state(); state != "connecting" {
		t.Fatalf("state = %q while pairing, want connecting", state)
	}

	session.publishPairingFailure("timeout", nil)

	if emission := next(t, session); emission.Type != protocol.EventPairingError {
		t.Fatalf("published %q first, want the pairing error", emission.Type)
	}
	emission := next(t, session)
	if emission.Type != protocol.EventSessionState {
		t.Fatalf("published %q, want the state the pairing left behind", emission.Type)
	}
	var body struct {
		State string `json:"state"`
	}
	if err := json.Unmarshal(emission.Payload, &body); err != nil {
		t.Fatalf("unmarshal the state: %v", err)
	}
	if body.State != "close" {
		t.Fatalf("published state %q, want close", body.State)
	}
	if state := session.state(); state != "close" {
		t.Fatalf("state = %q after the pairing ended, want close", state)
	}
}

// A fleet member that has handed its sessions on never opens those accounts again, so
// an entry kept until the next Open of the same id is one kept forever: every whatsmeow
// client the instance ever ran, with the device credentials and channels behind it.
func TestAClosedSessionLeavesTheEngineCache(t *testing.T) {
	t.Parallel()
	container := openStore(t)
	waEngine := mustEngine(t, container, Options{DeviceName: "fazer.ai test"}, zerolog.Nop())
	t.Cleanup(func() {
		if err := waEngine.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})

	for _, sid := range []string{"sid-1", "sid-2", "sid-3"} {
		opened, err := waEngine.Open(t.Context(), sid)
		if err != nil {
			t.Fatalf("Open %s: %v", sid, err)
		}
		// The lease moved, so the layer above closes it and never asks for it again.
		if err := opened.Close(); err != nil {
			t.Fatalf("Close %s: %v", sid, err)
		}
	}

	waEngine.mu.Lock()
	held := len(waEngine.sessions)
	waEngine.mu.Unlock()
	if held != 0 {
		t.Fatalf("the engine still holds %d closed sessions", held)
	}
}

// The same rule must not reach past the session that ended: a closed session and the one
// that replaced it share an id, and the replacement is the one still running.
func TestClosingASessionDoesNotEvictItsReplacement(t *testing.T) {
	t.Parallel()
	container := openStore(t)
	waEngine := mustEngine(t, container, Options{DeviceName: "fazer.ai test"}, zerolog.Nop())
	t.Cleanup(func() {
		if err := waEngine.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})

	first, err := waEngine.Open(t.Context(), "sid-1")
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	replacement, err := waEngine.Open(t.Context(), "sid-1")
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if replacement == first {
		t.Fatal("Open handed back a closed session")
	}

	// Closing the first one a second time must not take the running one with it.
	if err := first.Close(); err != nil {
		t.Fatalf("Close again: %v", err)
	}
	again, err := waEngine.Open(t.Context(), "sid-1")
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if again != replacement {
		t.Fatal("the engine built a second client over the credentials a live session is using")
	}
}

// whatsmeow strips a phone number down to its digits before it pairs, so a number typed
// with a plus and spaces pairs fine. What it must not do is leave this session reporting
// the number it was handed: `pairing.code` promises digits, and a client that validates
// the contract drops the event over the plus it sent us itself.
func TestAPairedNumberIsReportedAsDigits(t *testing.T) {
	t.Parallel()

	compiler := jsonschema.NewCompiler()
	digits, err := compiler.Compile(
		filepath.Join("..", "..", "..", "contract", "schema", "protocol.schema.json") + "#/definitions/digits",
	)
	if err != nil {
		t.Fatalf("compile the contract's phone number: %v", err)
	}

	for name, test := range map[string]struct{ typed, want string }{
		"already digits":     {"5511999990001", "5511999990001"},
		"an international +": {"+5511999990001", "5511999990001"},
		"spaced and dashed":  {"+55 11 99999-0001", "5511999990001"},
		"in brackets":        {"+55 (11) 99999 0001", "5511999990001"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			got := digitsOf(test.typed)
			if got != test.want {
				t.Fatalf("%q would be reported as %q, want %q", test.typed, got, test.want)
			}
			if err := digits.Validate(got); err != nil {
				t.Fatalf("%q is not what the contract calls a phone number: %v", got, err)
			}
		})
	}
}

// whatsmeow can have queued a Connected before a disconnect landed, and that handler
// clears the hang-up guard before it records the connection. A hang-up settling in
// between is one whose `close` the handler then paints over with `open`: the socket is
// down, the session says it is up, and no later event corrects it, because whatsmeow
// publishes nothing more for a socket it already closed.
func TestAHangUpThatFinishedIsNeverPaintedOverByALateConnect(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	// Read as they arrive, or the inbox fills and the handlers stop being what is under
	// test.
	go func() {
		//nolint:revive // an empty body is the point: keep the forwarder moving
		for range session.Events() {
		}
	}()

	// The deterministic half: a hang-up has to wait for a socket transition already in
	// progress, the same way every other one does. Nothing outside the session can pin a
	// handler mid-transition, so this is what pins the rule itself.
	session.transition.Lock()
	settled := make(chan struct{})
	go func() { defer close(settled); session.settleHangUp(nil) }()
	select {
	case <-settled:
		t.Fatal("a hang-up settled while another socket transition was in progress")
	case <-time.After(50 * time.Millisecond):
	}
	session.transition.Unlock()
	<-settled

	for round := range 500 {
		// Back to where a hang-up starts: a socket that is up and no guard standing.
		session.setConnected(true)
		session.mu.Lock()
		session.hungUp = false
		session.mu.Unlock()

		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); session.handle(&waEvents.Connected{}) }()
		go func() { defer wg.Done(); session.settleHangUp(nil) }()
		wg.Wait()

		if state := session.state(); state != "close" {
			t.Fatalf("round %d: a hang-up that finished left the session reporting %q", round, state)
		}
	}
}

// A dial that never reached WhatsApp produces no whatsmeow event, so a pairing that only
// answered its caller leaves the `connecting` it published standing for good.
func TestAPairingDialThatFailedIsReported(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "")
	run := session.startPairing(t.Context(), func() {})
	session.setDialing(true)

	session.abandonPairing(run, session.current(), "connect_failed", errors.New("no route to host"))

	if emission := next(t, session); emission.Type != protocol.EventPairingError {
		t.Fatalf("published %q, want the pairing failure", emission.Type)
	}
	emission := next(t, session)
	if emission.Type != protocol.EventSessionState {
		t.Fatalf("published %q, want the connection going down with the attempt", emission.Type)
	}
	var body struct {
		State  string `json:"state"`
		Reason string `json:"reason"`
	}
	if err := json.Unmarshal(emission.Payload, &body); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if body.State != "close" {
		t.Fatalf("the attempt ended with the session reporting %q", body.State)
	}
	if state := session.state(); state != "close" {
		t.Fatalf("session.status still answers %q for a pairing that ended", state)
	}
}

// The reader of the pairing channel reports WhatsApp's own outcomes through the same
// gate, so a run that ends here while a timeout is being published must not publish a
// second failure on top of it.
func TestAPairingIsGivenUpOnOnlyOnce(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "")
	run := session.startPairing(t.Context(), func() {})

	session.abandonPairing(run, session.current(), "connect_failed", errors.New("no route to host"))
	session.abandonPairing(run, session.current(), "connect_failed", errors.New("no route to host"))

	if emission := next(t, session); emission.Type != protocol.EventPairingError {
		t.Fatalf("published %q, want the pairing failure", emission.Type)
	}
	if emission := next(t, session); emission.Type != protocol.EventSessionState {
		t.Fatalf("published %q, want the connection going down", emission.Type)
	}
	select {
	case emission := <-session.Events():
		t.Fatalf("the second attempt to give up published %q as well", emission.Type)
	case <-time.After(100 * time.Millisecond):
	}
}

// whatsmeow keeps the device name in a package-level value it reads from the pairing
// handshake, so an engine assigning it is a write with no lock against every other one.
func TestBuildingEnginesAtOnceDoesNotRaceOverTheDeviceName(t *testing.T) {
	t.Parallel()

	container := openStore(t)
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// Not mustEngine: a Fatalf from a goroutine that is not the test's own
			// ends that goroutine and leaves the test believing it passed.
			waEngine, err := New(container, Options{DeviceName: fmt.Sprintf("fazer.ai test %d", i)}, zerolog.Nop())
			if err != nil {
				t.Errorf("New: %v", err)
				return
			}
			if err := waEngine.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
		}()
	}
	wg.Wait()
}

// whatsmeow closes its pairing channel from the goroutine that emits codes, and that
// goroutine is started by the first QR event. An attempt whose dial failed before one
// arrived therefore leaves the channel open for good: a reader that only ranges over it
// waits there for the life of the process, holding the session and the client behind it,
// once for every failed attempt.
func TestAPairingReaderStopsWhenTheAttemptIsGivenUpOn(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "")
	pairCtx, cancel := context.WithCancel(t.Context())
	defer cancel()
	run := session.startPairing(pairCtx, cancel)

	// Never closed, and never written to: whatsmeow's channel when the dial failed
	// before the first code.
	codes := make(chan wm.QRChannelItem)
	ready := make(chan bool, 1)
	reading := make(chan struct{})
	go func() {
		defer close(reading)
		session.readPairingWith(run, codes, func(arrived bool) { ready <- arrived }, false)
	}()

	session.abandonPairing(run, session.current(), "connect_failed", errors.New("no route to host"))

	select {
	case <-reading:
	case <-time.After(2 * time.Second):
		t.Fatal("the reader is still waiting on a channel whatsmeow is never going to close")
	}
	select {
	case arrived := <-ready:
		if arrived {
			t.Fatal("the reader reported a code that never came")
		}
	default:
		t.Fatal("nothing was told to the caller waiting for the connection")
	}
}

// The same for a session that is shut down while an attempt is open.
func TestAPairingReaderStopsWhenTheSessionCloses(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "")
	pairCtx, cancel := context.WithCancel(t.Context())
	defer cancel()
	run := session.startPairing(pairCtx, cancel)

	codes := make(chan wm.QRChannelItem)
	reading := make(chan struct{})
	go func() {
		defer close(reading)
		session.readPairingWith(run, codes, nil, true)
	}()

	if err := session.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	select {
	case <-reading:
	case <-time.After(2 * time.Second):
		t.Fatal("a closed session left a pairing reader waiting for good")
	}
}

// WhatsApp revokes the device before anything local runs, so from the moment Logout
// returns the account is unlinked whatever this process manages to do next. Holding the
// news behind a database round trip means a store that stopped answering leaves the
// operator looking at a session that was logged out minutes ago, over credentials
// WhatsApp threw away.
func TestALogoutWhatsappAcceptedIsPublishedEvenWhenTheCleanupFails(t *testing.T) {
	t.Parallel()

	session, container := newTestSession(t, "5511999990001")
	session.logout = func(context.Context, *wm.Client) error { return nil }
	// The store stops answering the moment after WhatsApp accepted the logout.
	if err := container.Close(); err != nil {
		t.Fatalf("Close the store: %v", err)
	}

	if err := session.Logout(t.Context()); err == nil {
		t.Fatal("a cleanup that failed was reported as a logout that went through")
	}

	emission := next(t, session)
	if emission.Type != protocol.EventSessionLoggedOut {
		t.Fatalf("published %q, want the account being logged out", emission.Type)
	}
	if state := session.state(); state == "open" {
		t.Fatal("the session still reports itself open over credentials WhatsApp revoked")
	}
}

// And the ordinary logout still says so once, in front of the rebuild.
func TestALogoutThatWentThroughIsPublishedBeforeTheRebuild(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	session.logout = func(context.Context, *wm.Client) error { return nil }

	if err := session.Logout(t.Context()); err != nil {
		t.Fatalf("Logout: %v", err)
	}
	if emission := next(t, session); emission.Type != protocol.EventSessionLoggedOut {
		t.Fatalf("published %q, want the account being logged out", emission.Type)
	}
}

// whatsmeow unlinks the device, disconnects, and only then deletes the local one, so a
// logout that fails can be the deletion alone: WhatsApp has already revoked the device.
// A command that answers with an error and says nothing else leaves the client treating
// an account it no longer has as paired.
func TestALogoutThatFailedAfterTheRequestWentOutIsStillReported(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	session.logout = func(context.Context, *wm.Client) error {
		return errors.New("error deleting data from store: database is closed")
	}

	if err := session.Logout(t.Context()); err == nil {
		t.Fatal("a logout that failed was reported as one that went through")
	}
	if emission := next(t, session); emission.Type != protocol.EventSessionLoggedOut {
		t.Fatalf("published %q, want the account being logged out", emission.Type)
	}
}

// And a logout that never left this process says nothing: the device is untouched on
// both sides, and telling the operator it is gone costs them a pairing for a command
// that visibly failed.
func TestALogoutThatNeverLeftSaysNothing(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	session.logout = func(context.Context, *wm.Client) error { return wm.ErrNotLoggedIn }

	if err := session.Logout(t.Context()); err == nil {
		t.Fatal("a logout that never left was reported as one that went through")
	}
	select {
	case emission := <-session.Events():
		t.Fatalf("published %q for a logout that never reached WhatsApp", emission.Type)
	case <-time.After(100 * time.Millisecond):
	}
}

// Authentication can have queued a Connected before the unlink landed. Left ungated, that
// handler sets the state back to connected and publishes `open` on top of
// session.logged_out, over credentials the account has revoked.
func TestALateConnectDoesNotReviveALoggedOutSession(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	session.logout = func(context.Context, *wm.Client) error { return nil }
	session.setConnected(true)

	if err := session.Logout(t.Context()); err != nil {
		t.Fatalf("Logout: %v", err)
	}
	if emission := next(t, session); emission.Type != protocol.EventSessionLoggedOut {
		t.Fatalf("published %q, want the account being logged out", emission.Type)
	}

	session.handle(&waEvents.Connected{})

	if state := session.state(); state == "open" {
		t.Fatal("a connection queued behind the unlink put a logged-out session back up")
	}
	select {
	case emission := <-session.Events():
		t.Fatalf("published %q after the account was logged out", emission.Type)
	case <-time.After(100 * time.Millisecond):
	}
}

// whatsmeow dispatches from whichever goroutine produced the event, so authentication
// finishing can land after the thing that ended the connection. A terminal transition
// that does not refuse it is one the handler paints over: `open` on top of the event
// that just said the socket is gone, with nothing arriving later to correct it.
func TestATerminalTransitionRefusesTheConnectQueuedBehindIt(t *testing.T) {
	t.Parallel()

	for name, end := range map[string]func(*Session){
		"a stream somebody else took": func(session *Session) {
			session.handle(&waEvents.StreamReplaced{})
		},
		"a pairing that failed": func(session *Session) {
			session.publishPairingFailure("timeout", nil)
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			session, _ := newTestSession(t, "5511999990001")
			session.setConnected(true)

			end(session)
			drain(t, session)

			session.handle(&waEvents.Connected{})

			if state := session.state(); state == "open" {
				t.Fatal("a connection queued behind the end of the socket put the session back up")
			}
			select {
			case emission := <-session.Events():
				t.Fatalf("published %q after the socket was gone", emission.Type)
			case <-time.After(100 * time.Millisecond):
			}
		})
	}
}

// drain reads whatever a transition published, so what follows it is what a test is
// looking at.
func drain(t *testing.T, session *Session) {
	t.Helper()
	drainSeeingTheWorker(t, session, func() {})
}

// drainSeeingTheWorker is drain with a call each time the stream has gone quiet and the
// contact worker is still running, which is the instant a drain that only watched the
// stream would have returned.
func drainSeeingTheWorker(t *testing.T, session *Session, busy func()) {
	t.Helper()
	// The contact worker runs off the dispatch, reading the store the test is about to
	// change (#448). A quiet stream is not a quiet session until it has stopped. It waits
	// for each of its events to be settled, and drain settles nothing: a test whose book
	// has names reads them with contactUpdates instead.
	deadline := time.Now().Add(10 * time.Second)
	for {
		select {
		case _, open := <-session.Events():
			if !open {
				return
			}
		case <-time.After(100 * time.Millisecond):
			if !session.contactsRunning() {
				return
			}
			busy()
			if time.Now().After(deadline) {
				t.Fatal("the contact worker was still running after drain gave it 10s: " +
					"a contact.updated drained here was never settled")
			}
		}
	}
}

func (s *Session) contactsRunning() bool {
	s.contacts.mu.Lock()
	defer s.contacts.mu.Unlock()
	return s.contacts.running
}

// A logout that never left this process is the commonest way to reach a session
// whatsmeow is already reconnecting. Treating it as a socket this session is done with
// would have the reconnect closed the moment it lands, for a command that failed and
// kept its credentials.
func TestALogoutThatNeverLeftLeavesTheReconnectAlone(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	session.logout = func(context.Context, *wm.Client) error { return wm.ErrNotConnected }

	if err := session.Logout(t.Context()); err == nil {
		t.Fatal("a logout that never left was reported as one that went through")
	}

	// whatsmeow's own reconnect finishes.
	session.handle(&waEvents.Connected{})

	if state := session.state(); state != "open" {
		t.Fatalf("the session reports %q after a reconnect it should have kept", state)
	}
	if emission := next(t, session); emission.Type != protocol.EventSessionState {
		t.Fatalf("published %q, want the session coming back up", emission.Type)
	}
}

// A terminal outcome takes the connection down and raises the guard that refuses a late
// connect. Retiring the run it belongs to has to happen first: a replacement attempt
// starting in between would have this one close the socket it just opened, and the
// operator's retry would fail for reasons of its own.
func TestAPairingIsRetiredBeforeItsOutcomeIsPublished(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "")
	run := session.startPairing(t.Context(), func() {})

	// publishPairingFailure takes this to change the socket's state, so holding it pins
	// the publication where a replacement attempt would start.
	session.transition.Lock()
	published := make(chan struct{})
	go func() {
		defer close(published)
		session.publishPairing(run, wm.QRChannelTimeout, true)
	}()

	// The pairing error goes out before the state change, so waiting for it is what puts
	// the publication inside the window under test.
	if emission := next(t, session); emission.Type != protocol.EventPairingError {
		t.Fatalf("published %q, want the pairing failure", emission.Type)
	}
	if session.isCurrentPairing(run) {
		t.Fatal("a run publishing its terminal outcome is still the one a replacement would replace")
	}

	session.transition.Unlock()
	<-published
}

// whatsmeow publishes these three only from the branch that told the socket to stay down,
// so nothing is going to reconnect and nothing else is going to take the state with it. A
// Connected the socket produced on its way out would otherwise put the session back up
// over a connection whatsmeow will not make again, and a resume would then find nothing to
// do.
func TestAnEndedConnectionRefusesTheConnectQueuedBehindIt(t *testing.T) {
	t.Parallel()

	for name, arrive := range map[string]func(*Session){
		"a temporary ban": func(session *Session) {
			session.handle(&waEvents.TemporaryBan{Code: waEvents.TempBanReason(101)})
		},
		"a client WhatsApp will not talk to": func(session *Session) {
			session.handle(&waEvents.ClientOutdated{})
		},
		"a connection WhatsApp refused": func(session *Session) {
			session.handle(&waEvents.ConnectFailure{Reason: waEvents.ConnectFailureReason(400)})
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			session, _ := newTestSession(t, "5511999990001")
			session.setConnected(true)

			arrive(session)
			drain(t, session)

			session.handle(&waEvents.Connected{})

			if state := session.state(); state == "open" {
				t.Fatal("a connection queued behind the end of the socket put the session back up")
			}
			select {
			case emission := <-session.Events():
				t.Fatalf("published %q for a socket whatsmeow will not make again", emission.Type)
			case <-time.After(100 * time.Millisecond):
			}
		})
	}
}

// The contract carries a standalone `pairing.request_code`, and it asks for the same
// thing a connect with `pairing: "code"` asks for. Refusing it as not supported by a
// build that advertises code pairing leaves a client holding a command the contract gave
// it and nothing to do with it.
func TestARequestForACodeReachesTheCodePairing(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "")

	// Without a number, which is where the code flow stops before it touches the
	// network — and the message it stops with is the one only that flow produces, so it
	// says which path the command took and not merely that it was not refused outright.
	_, err := session.Execute(t.Context(), &protocol.Command{
		V: protocol.Version, ID: "c1", Type: protocol.CommandPairingRequestCode,
		SID: "s1", TS: 1787000000000, Payload: json.RawMessage(`{"phone":"+++"}`),
	})

	if errors.Is(err, engine.ErrNotSupported) {
		t.Fatal("a command the contract carries was refused as one this connector does not know")
	}
	var coded *protocol.Error
	if !errors.As(err, &coded) || coded.Code != protocol.ErrorInvalidPayload {
		t.Fatalf("Execute answered %v, want invalid_payload from the code pairing", err)
	}
	if !strings.Contains(coded.Message, "code pairing") {
		t.Fatalf("the refusal reads %q, which is not the code flow answering", coded.Message)
	}
}

// A manual disconnect is followed by no Disconnected, so the guard that refuses the
// Connected whatsmeow had already queued has to come off for the next connect — and the
// state that decides whether that connect dials has to be read in the same breath.
// Read afterwards, the queued Connected lands in between: the guard is down, so it is
// announced rather than refused, and the resume is told the session is already open over
// a socket that is down for good, with nothing arriving later to say otherwise.
func TestDroppingTheHangUpGuardAndReadingTheStateIsOneStep(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	session.setConnected(true)
	session.settleHangUp(nil)
	if emission := next(t, session); emission.Type != protocol.EventSessionState {
		t.Fatalf("published %q, want the socket coming down", emission.Type)
	}

	// The Connected handler takes this for the length of the transition it announces, so
	// holding it here is the queued event caught mid-flight.
	session.transition.Lock()
	standing := make(chan string, 1)
	go func() {
		state, _ := session.dropHangUp()
		standing <- state
	}()

	select {
	case state := <-standing:
		t.Fatalf("the guard came down and answered %q without waiting for the transition in flight", state)
	case <-time.After(100 * time.Millisecond):
	}
	session.transition.Unlock()

	if state := <-standing; state != "close" {
		t.Fatalf("the connect was handed %q for a socket the operator closed, so it will not dial", state)
	}
}

// And the guard still does its job on the way through: a Connected the library had queued
// before the disconnect completed is answered by closing that socket, not by announcing
// it.
func TestAConnectQueuedBehindADisconnectIsStillRefused(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	session.setConnected(true)
	session.settleHangUp(nil)
	drain(t, session)

	session.handle(&waEvents.Connected{})
	if state, _ := session.dropHangUp(); state != "close" {
		t.Fatalf("the connect was handed %q over a socket that is down", state)
	}
	select {
	case emission := <-session.Events():
		t.Fatalf("published %q for a socket the operator had already closed", emission.Type)
	case <-time.After(100 * time.Millisecond):
	}
}

// whatsmeow dispatches Disconnected from a goroutine of its own, so a remote drop that
// landed just before a disconnect completed is handled just after it. Taking it at face
// value publishes `reconnecting` on top of the `close` that settled, for a socket
// whatsmeow was told to stay off and will not dial again — and the flag outlives the
// event, because the Connected that follows is answered by closing the socket rather than
// by clearing it. resume then reads the session as one whatsmeow is already recovering
// and returns without dialling, which is a session that never comes back.
func TestADropFromASocketAlreadyHungUpDoesNotAnnounceARetry(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	session.setConnected(true)

	session.settleHangUp(nil)
	if emission := next(t, session); emission.Type != protocol.EventSessionState {
		t.Fatalf("published %q, want the socket coming down", emission.Type)
	}

	// The remote drop whatsmeow had already queued.
	session.handle(&waEvents.Disconnected{})

	if state := session.state(); state != "close" {
		t.Fatalf("the session reports %q after a drop it had already closed over, want close", state)
	}
	select {
	case emission := <-session.Events():
		t.Fatalf("published %q on top of the close the operator asked for", emission.Type)
	case <-time.After(100 * time.Millisecond):
	}

	// And the Connected that follows does not clear it either: that handler answers an
	// uninvited socket by closing it. So the state resume reads has to be right here and
	// not a moment later, because nothing after this corrects it.
	session.handle(&waEvents.Connected{})
	drain(t, session)
	if state := session.state(); state != "close" {
		t.Fatalf("the session reports %q, which resume takes as a recovery to leave alone", state)
	}
}

// A logout attempted while whatsmeow is reconnecting comes back before anything is sent,
// and the reconnect is still going. Calling the session offline there has `session.status`
// answer `close` for a connection that is coming back, and a resume start a second dial
// alongside the library's own.
func TestALogoutThatNeverLeftLeavesTheStateAsItWas(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	session.logout = func(context.Context, *wm.Client) error { return wm.ErrNotConnected }
	session.setConnected(false)
	session.setReconnecting(true, time.Now())

	if err := session.Logout(t.Context()); err == nil {
		t.Fatal("a logout that never left was reported as one that went through")
	}
	if state := session.state(); state != "reconnecting" {
		t.Fatalf("the session reports %q for a reconnect the library is still running", state)
	}
}

// The cleanup and the rebuild both run before the event that tells a client WhatsApp
// revoked the account, and neither may take the session's whole lifetime: a database that
// stalls would hold the news for as long as the process runs.
func TestAnExternalLogoutIsPublishedEvenWhenTheStoreStalls(t *testing.T) {
	t.Parallel()

	session, container := newTestSession(t, "5511999990001")
	session.storeLimit = 100 * time.Millisecond

	// The store keeps one connection, so holding it is what makes every query after it
	// wait: a database that stalls rather than one that answers with an error.
	held, err := container.DB().Conn(t.Context())
	if err != nil {
		t.Fatalf("take the store's connection: %v", err)
	}
	t.Cleanup(func() { _ = held.Close() })

	before := time.Now()
	session.handle(&waEvents.LoggedOut{OnConnect: false, Reason: waEvents.ConnectFailureLoggedOut})

	if emission := next(t, session); emission.Type != protocol.EventSessionLoggedOut {
		t.Fatalf("published %q, want the account being logged out", emission.Type)
	}
	// The bound is what makes the news arrive at all: on the session's own lifetime, a
	// store that never answers holds it for as long as the process runs.
	if spent := time.Since(before); spent > 20*session.storeLimit {
		t.Fatalf("the account being logged out took %s to reach the client, on a store bound of %s",
			spent, session.storeLimit)
	}
}

// WhatsApp can revoke a device while authentication is still finishing, and whatsmeow
// expects that disconnect and publishes nothing more for it. A Connected it had already
// queued would then set the state back to connected and publish `open` after
// session.logged_out, over an account that is gone, with nothing arriving later to
// correct it.
func TestALateConnectDoesNotReviveAnAccountWhatsappRevoked(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	session.storeLimit = 100 * time.Millisecond
	session.setConnected(true)

	session.handle(&waEvents.LoggedOut{OnConnect: false, Reason: waEvents.ConnectFailureLoggedOut})
	if emission := next(t, session); emission.Type != protocol.EventSessionLoggedOut {
		t.Fatalf("published %q, want the account being logged out", emission.Type)
	}

	session.handle(&waEvents.Connected{})

	if state := session.state(); state == "open" {
		t.Fatal("a connection queued behind the revocation put the session back up")
	}
	select {
	case emission := <-session.Events():
		t.Fatalf("published %q for an account WhatsApp has revoked", emission.Type)
	case <-time.After(100 * time.Millisecond):
	}
}

// A connect drops the guard on the way in, because a manual disconnect is followed by no
// event that would undo it. A request refused before anything is opened has to put it
// back: otherwise a Connected the library queued before that disconnect reports a socket
// that is down as open, and nothing arrives later to correct it.
func TestARefusedConnectPutsTheDisconnectGuardBack(t *testing.T) {
	t.Parallel()

	for name, request := range map[string]engine.ConnectRequest{
		"resuming a session that never paired": {Pairing: "resume"},
		"code pairing with no number":          {Pairing: "code"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			session, _ := newTestSession(t, "")
			session.setConnected(true)

			// The operator disconnects, and whatsmeow has a Connected already on its way.
			session.settleHangUp(nil)
			drain(t, session)

			if err := session.Connect(t.Context(), request); err == nil {
				t.Fatal("the request was accepted, so there is no guard to put back")
			}

			session.handle(&waEvents.Connected{})

			if state := session.state(); state == "open" {
				t.Fatal("a connection queued before the disconnect put the session back up")
			}
			select {
			case emission := <-session.Events():
				t.Fatalf("published %q for a socket the operator had disconnected", emission.Type)
			case <-time.After(100 * time.Millisecond):
			}
		})
	}
}

// WhatsApp routes some accounts through a passkey handoff: it asks the operator's browser
// to sign a WebAuthn challenge, and the pairing carries on once it answers. Treating
// those items as a terminal outcome is a pairing that dies on every one of those accounts,
// under a reason that names none of it.
func TestAPasskeyHandoffIsRelayedInsteadOfEndingThePairing(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "")
	run := session.startPairing(t.Context(), func() {})

	challenge := &waTypes.WebAuthnPublicKey{
		Challenge: []byte("a challenge"), Timeout: 60000, RelyingPartID: "web.whatsapp.com",
		UserVerification: "required",
	}
	session.publishPairing(run, wm.QRChannelItem{
		Event: wm.QRChannelEventPasskeyRequest, PasskeyRequest: &waEvents.PairPasskeyRequest{PublicKey: challenge},
	}, true)

	emission := next(t, session)
	if emission.Type != protocol.EventPairingPasskeyRequest {
		t.Fatalf("published %q, want the passkey challenge", emission.Type)
	}
	var request struct {
		RequestID string                     `json:"request_id"`
		PublicKey *waTypes.WebAuthnPublicKey `json:"public_key"`
	}
	if err := json.Unmarshal(emission.Payload, &request); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if request.RequestID != run.id {
		t.Fatalf("the challenge names %q, want the attempt's own %q", request.RequestID, run.id)
	}
	if request.PublicKey == nil || request.PublicKey.RelyingPartID != challenge.RelyingPartID {
		t.Fatalf("the challenge did not survive the trip: %+v", request.PublicKey)
	}
	if !session.isCurrentPairing(run) {
		t.Fatal("the attempt was retired over an item that is progress, not an outcome")
	}

	// And the code the operator checks against their phone is progress too.
	session.publishPairing(run, wm.QRChannelItem{
		Event:               wm.QRChannelEventPasskeyResponse,
		PasskeyConfirmation: &waEvents.PairPasskeyConfirmation{Code: "ABCD-1234"},
	}, true)

	emission = next(t, session)
	if emission.Type != protocol.EventPairingPasskeyConfirmation {
		t.Fatalf("published %q, want the passkey confirmation code", emission.Type)
	}
	if !session.isCurrentPairing(run) {
		t.Fatal("the attempt was retired over the confirmation code")
	}
}

// An answer naming an attempt this session has moved on from is refused rather than sent:
// WhatsApp would take it as the current one's, and the operator would be watching a
// pairing that fails for a reason belonging to the one before it.
func TestAPasskeyAnswerForAnotherAttemptIsRefused(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "")
	stale := session.startPairing(t.Context(), func() {})
	session.startPairing(t.Context(), func() {})

	for name, command := range map[string]*protocol.Command{
		"a credential": {
			V: protocol.Version, ID: "c1", Type: protocol.CommandPairingPasskeyResponse,
			SID: "s1", TS: 1787000000000,
			Payload: json.RawMessage(`{"request_id":"` + stale.id + `","credential":{"id":"x","type":"public-key"}}`),
		},
		"a confirmation": {
			V: protocol.Version, ID: "c2", Type: protocol.CommandPairingPasskeyConfirm,
			SID: "s1", TS: 1787000000000,
			Payload: json.RawMessage(`{"request_id":"` + stale.id + `","confirmed":true}`),
		},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := session.Execute(t.Context(), command)
			var coded *protocol.Error
			if !errors.As(err, &coded) {
				t.Fatalf("Execute returned %v, want a protocol error", err)
			}
		})
	}
}

// An outdated build ends a pairing without a Disconnected behind it: whatsmeow tells the
// socket to stay down and publishes nothing more. The state has to come down with it, and
// it does because the general handler goes offline before it stands aside for the QR
// reader to publish the event. Pinning that here because the split reads as if the reader
// owned both halves: leave the state to it and `session.status` answers `connecting` for a
// connection nothing is going to make.
func TestAnOutdatedBuildDuringPairingLeavesTheSessionClosed(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "")
	run := session.startPairing(t.Context(), func() {})
	session.setDialing(true)

	// The order whatsmeow dispatches in: our handler is registered when the client is
	// built, before GetQRChannel adds the reader's.
	session.handle(&waEvents.ClientOutdated{})
	session.publishPairing(run, wm.QRChannelClientOutdated, true)
	// whatsmeow closes the pairing channel behind a terminal item, which is what retires
	// the run in the reader.
	session.endPairing(run)

	if emission := next(t, session); emission.Type != protocol.EventSessionClientOutdated {
		t.Fatalf("published %q, want the outdated build", emission.Type)
	}
	if state := session.state(); state != "close" {
		t.Fatalf("the session reports %q after an outdated build ended its pairing, want close", state)
	}
}

// The contract requires `confirmed`, and the reason it does is that its two values mean
// opposite things to the operator: one carries the pairing on, the other ends it. Read
// into a plain bool an absent flag becomes the second one, so a client that sends a
// truncated payload ends the attempt and is told it succeeded, which is exactly what it
// is told when the operator genuinely refused.
func TestAConfirmationThatSaysNothingIsRefusedRatherThanReadAsNo(t *testing.T) {
	t.Parallel()

	for name, payload := range map[string]string{
		"an omitted flag": `{"request_id":%q}`,
		"a null flag":     `{"request_id":%q,"confirmed":null}`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			session, _ := newTestSession(t, "")
			run := session.startPairing(t.Context(), func() {})

			_, err := session.Execute(t.Context(), &protocol.Command{
				V: protocol.Version, ID: "c1", Type: protocol.CommandPairingPasskeyConfirm,
				SID: "s1", TS: 1787000000000,
				Payload: json.RawMessage(fmt.Sprintf(payload, run.id)),
			})

			var coded *protocol.Error
			if !errors.As(err, &coded) || coded.Code != protocol.ErrorInvalidPayload {
				t.Fatalf("Execute answered %v, want invalid_payload", err)
			}
			// And the attempt it named is untouched: the operator's browser can still
			// answer once it sends a payload that says something.
			if !session.isCurrentPairing(run) {
				t.Fatal("a payload that said nothing ended the pairing the operator is watching")
			}
			select {
			case emission := <-session.Events():
				t.Fatalf("published %q for a confirmation that carried no answer", emission.Type)
			case <-time.After(100 * time.Millisecond):
			}
		})
	}
}

// Some terminal outcomes leave the socket up. A code scanned on a phone without
// multidevice is the one that matters: whatsmeow will not open a second pairing channel
// on a live socket, so the operator's corrected attempt is refused until WhatsApp's own
// codes run out, for a reason that has nothing to do with it.
func TestAPairingThatEndedPutsTheSocketBack(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "")
	cancelled := make(chan struct{})
	run := session.startPairing(t.Context(), func() { close(cancelled) })

	session.publishPairing(run, wm.QRChannelScannedWithoutMultidevice, true)
	drain(t, session)

	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Fatal("the attempt kept its pairing channel open, so a corrected one cannot start")
	}
	if !session.isStale() {
		t.Fatal("the client was left for the next attempt to inherit the finished channel")
	}
}

// whatsmeow holds its socket lock for the length of a dial and Disconnect waits for the
// same lock, so a disconnect can outlive the command that asked for it: that command is
// answered with a failure and the socket goes down a moment later regardless. A connect
// answered `open` in between is one the older disconnect then closes underneath, which is
// the two commands taking effect in the opposite order to the one they were sent in.
func TestAConnectWaitsForADisconnectThatOutlivedItsCommand(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	blocked := make(chan struct{})
	t.Cleanup(func() { close(blocked) })
	session.disconnect = func(*wm.Client) { <-blocked }
	session.setConnected(true)

	brief, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if err := session.Disconnect(brief); err == nil {
		t.Fatal("a disconnect still holding the socket was reported as done")
	}

	// The socket is still up, and the disconnect that will close it has not landed.
	next, cancelNext := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancelNext()
	if err := session.Connect(next, engine.ConnectRequest{Pairing: "resume"}); err == nil {
		t.Fatal("a connect was answered while the disconnect before it was still going")
	}
}

// And once it lands, the next connect goes through rather than waiting for good.
func TestAConnectGoesAheadOnceTheDisconnectLanded(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	release := make(chan struct{})
	session.disconnect = func(*wm.Client) { <-release }
	session.setConnected(true)

	brief, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if err := session.Disconnect(brief); err == nil {
		t.Fatal("a disconnect still holding the socket was reported as done")
	}
	close(release)

	waited := make(chan error, 1)
	go func() {
		waited <- session.awaitHangUp(t.Context())
	}()
	select {
	case err := <-waited:
		if err != nil {
			t.Fatalf("waiting for a disconnect that landed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("a disconnect that finished is still being waited on")
	}
}

// A count alone starts over whenever a session is rebuilt — a restart, a lease moving —
// so the first conversation of the new one would answer to the name the last one used. An
// answer still in flight from before would then be sent to WhatsApp against a challenge it
// was never meant for, and end the attempt the operator is watching.
func TestAPairingNameIsNotReusedByASessionRebuilt(t *testing.T) {
	t.Parallel()

	names := make(map[string]struct{})
	for range 8 {
		// A rebuilt session for the same account, which is what a restart or a lease
		// moving leaves behind.
		session, _ := newTestSession(t, "")
		run := session.startPairing(t.Context(), func() {})
		if _, seen := names[run.id]; seen {
			t.Fatalf("a rebuilt session answers to %q, the name one before it used", run.id)
		}
		names[run.id] = struct{}{}
	}
}

// And the confirmation carries the name the client answers with, or there is no way to
// address the reply.
func TestThePasskeyConfirmationCarriesTheNameToAnswerWith(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "")
	run := session.startPairing(t.Context(), func() {})

	session.publishPairing(run, wm.QRChannelItem{
		Event:               wm.QRChannelEventPasskeyResponse,
		PasskeyConfirmation: &waEvents.PairPasskeyConfirmation{Code: "4821"},
	}, true)

	emission := next(t, session)
	var body struct {
		RequestID string `json:"request_id"`
		Code      string `json:"code"`
	}
	if err := json.Unmarshal(emission.Payload, &body); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if body.RequestID != run.id {
		t.Fatalf("the confirmation names %q, want the attempt's own %q", body.RequestID, run.id)
	}
	validateAgainstContract(t, "event_pairing_passkey_confirmation", emission.Payload)
}

// validateAgainstContract checks a payload against the definition the contract names, and
// then that the contract names every field it carries.
//
// The second half is the one that matters here: the schema accepts extra properties, so a
// field the connector publishes and the schema does not declare validates perfectly and is
// invisible to a client generated from the contract — which for a `request_id` means no way
// to address the reply it exists to be answered with.
func validateAgainstContract(t *testing.T, definition string, payload json.RawMessage) {
	t.Helper()

	path := filepath.Join("..", "..", "..", "contract", "schema", "protocol.schema.json")
	compiler := jsonschema.NewCompiler()
	schema, err := compiler.Compile(path + "#/definitions/" + definition)
	if err != nil {
		t.Fatalf("compile %s: %v", definition, err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(payload, &decoded); err != nil {
		t.Fatalf("unmarshal the payload for %s: %v", definition, err)
	}
	if err := schema.Validate(decoded); err != nil {
		t.Fatalf("the payload does not match %s: %v", definition, err)
	}

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read the contract: %v", err)
	}
	var contract struct {
		Definitions map[string]struct {
			Properties map[string]json.RawMessage `json:"properties"`
		} `json:"definitions"`
	}
	if err := json.Unmarshal(raw, &contract); err != nil {
		t.Fatalf("read the contract: %v", err)
	}
	declared := contract.Definitions[definition].Properties
	for field := range decoded {
		if _, ok := declared[field]; !ok {
			t.Fatalf("%s carries %q and the contract does not name it", definition, field)
		}
	}
}

// Retiring a conversation clears it and only then publishes and puts its socket back. A
// replacement installed in between is one the attempt that just ended disconnects the
// socket of, and marks stale: the operator's corrected attempt fails for reasons belonging
// to the one before it.
func TestAReplacementPairingWaitsForTheOneItReplaces(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "")
	run := session.startPairing(t.Context(), func() {})

	// publishPairingFailure takes this to change the socket's state, so holding it pins
	// the retirement exactly where a replacement would slip in.
	session.transition.Lock()
	retired := make(chan struct{})
	go func() {
		defer close(retired)
		session.publishPairing(run, wm.QRChannelTimeout, true)
	}()
	if emission := next(t, session); emission.Type != protocol.EventPairingError {
		t.Fatalf("published %q, want the pairing failure", emission.Type)
	}

	started := make(chan *pairingRun, 1)
	go func() { started <- session.startPairing(t.Context(), func() {}) }()
	select {
	case <-started:
		t.Fatal("a replacement started while the attempt before it was still being torn down")
	case <-time.After(100 * time.Millisecond):
	}

	session.transition.Unlock()
	<-retired
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("the replacement never started once the attempt before it was done")
	}
}

// A session that has stopped writes nothing more, whatever context it is handed.
//
// The context it was connected with is cancelled on the way out, and that already refuses
// every write a node handler makes. This asks with a live context instead, which is what
// the work whatsmeow detaches from the connection context arrives with -- a history sync
// storing its secrets, a key share storing its app-state keys -- and is the half the fence
// exists for. Written by an instance that has handed the session on, those land on top of
// whatever the new owner has learned since.
func TestASessionThatStoppedWritesNothingMore(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	device := session.current().Store

	const address = "5511999990002.0"
	if err := device.Identities.PutIdentity(t.Context(), address, [32]byte{1}); err != nil {
		t.Fatalf("a session that is running could not write: %v", err)
	}

	if err := session.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	err := device.Identities.PutIdentity(t.Context(), address, [32]byte{2})
	if !errors.Is(err, store.ErrNotOwned) {
		t.Fatalf("a session that stopped wrote an identity anyway: %v", err)
	}
	// And a read still answers: what a peer cannot afford is this instance writing, not
	// this instance looking.
	if _, err := device.Identities.IsTrustedIdentity(t.Context(), address, [32]byte{1}); err != nil {
		t.Errorf("a stopped session cannot read its own keys either: %v", err)
	}
}

// A session builds more than one device over its life: a logout and a mapping that went
// stale both send it back for another, and the client it adopts then is the one doing the
// writing for the rest of the session. Fenced at Open and nowhere else, that replacement
// would run raw while Close went on dropping a fence in front of a device nobody uses.
func TestASessionThatRebuiltIsStillFenced(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	if err := session.rebuild(t.Context()); err != nil {
		t.Fatalf("rebuild: %v", err)
	}
	device := session.current().Store

	const address = "5511999990002.0"
	if err := device.Identities.PutIdentity(t.Context(), address, [32]byte{1}); err != nil {
		t.Fatalf("a session that had just rebuilt could not write: %v", err)
	}
	if err := session.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := device.Identities.PutIdentity(t.Context(), address, [32]byte{2}); !errors.Is(err, store.ErrNotOwned) {
		t.Fatalf("the device a rebuild adopted wrote after the session stopped: %v", err)
	}
}

// Closed and fenced are one transition, not two. What an Open racing a Close reads to
// decide it may build the replacement is the closed flag, so a session that reports itself
// closed while its fence is still up is a session two clients can write through. The order
// is held by both living in one critical section; this is the half a test can see, which is
// that closing drops it at all.
func TestClosingASessionDropsItsFence(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	if session.store.Dropped() {
		t.Fatal("a session that is running is already fenced")
	}
	if err := session.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if !session.Closed() {
		t.Fatal("Close returned and the session does not report itself closed")
	}
	if !session.store.Dropped() {
		t.Error("a closed session still holds its fence up")
	}
}

// The device stores are not the only writes a session makes. The mapping that says which
// device it paired is this connector's own table, and the pairing callback writes it -- late
// enough, if a Close races the end of a pairing, to land on the mapping the replacement has
// already written. Same for the coordinates a media message keeps.
func TestASessionThatStoppedWritesNoMappingEither(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "5511999990001")
	jid, err := waTypes.ParseJID("5511999990009:7@" + waTypes.DefaultUserServer)
	if err != nil {
		t.Fatalf("ParseJID: %v", err)
	}

	if err := session.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if err := session.store.Bind(t.Context(), jid); !errors.Is(err, store.ErrNotOwned) {
		t.Errorf("a session that stopped rebound its mapping: %v", err)
	}
	part := store.MediaPart{MessageID: "3EB0LATE", ChatKind: "phone", ChatID: "5511999990009", Kind: "image"}
	if err := session.store.PutMediaPart(t.Context(), &part, time.Now()); !errors.Is(err, store.ErrNotOwned) {
		t.Errorf("a session that stopped kept a media part: %v", err)
	}
	if err := session.store.ForgetCredentialsAndDesired(t.Context()); !errors.Is(err, store.ErrNotOwned) {
		t.Errorf("a session that stopped deleted its own device: %v", err)
	}
}

// whatsmeow publishes these three from the branch that told the socket to stay down, so
// nothing is going to reconnect: the session is finished until somebody asks it to try
// again. Saying so on the emission is what lets the connector hand the lease back --
// otherwise the account belongs to an instance with nothing left to try, and no peer
// touches it. The two that are not here are the ones something does come back from.
func TestTheStatesWhatsmeowDoesNotComeBackFromRetireTheSession(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name    string
		event   any
		want    protocol.EventType
		retires bool
	}{
		{name: "a temporary ban", want: protocol.EventSessionTemporaryBan, retires: true,
			event: &waEvents.TemporaryBan{Code: waEvents.TempBanReason(101)}},
		{name: "a client WhatsApp will not talk to", want: protocol.EventSessionClientOutdated,
			retires: true, event: &waEvents.ClientOutdated{}},
		{name: "a connect it refused", want: protocol.EventSessionConnectFailure, retires: true,
			event: &waEvents.ConnectFailure{Reason: waEvents.ConnectFailureServiceUnavailable}},
		// A disconnect is whatsmeow's own to reconnect from, and a logout leaves a session
		// that can pair again. Neither is finished with.
		{name: "a disconnect", want: protocol.EventSessionState, event: &waEvents.Disconnected{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			session, _ := newTestSession(t, "5511999990001")
			session.setConnected(true)
			session.handle(tc.event)

			emission := next(t, session)
			if emission.Type != tc.want {
				t.Fatalf("the session published %s, want %s", emission.Type, tc.want)
			}
			if emission.Retires != tc.retires {
				t.Errorf("the emission retires the session: %v, want %v", emission.Retires, tc.retires)
			}
		})
	}
}

// A pairing that WhatsApp refuses for the build's version leaves a session nothing can
// bring back, and the handler stands aside there: whatsmeow delivers the outdated event to
// the pairing channel as well, and two canonical events for one outcome is worse than
// either. So it is the run's own last event that finishes the session -- after the pairing
// has said how it ended, not instead of it.
func TestAPairingRefusedForTheBuildFinishesTheSession(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "")
	pairCtx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	run := session.startPairing(pairCtx, cancel)

	// Exactly what whatsmeow does with a build WhatsApp will not talk to: the refusal is
	// the last item on the channel and the channel closes on the same step, so the reader
	// returns with no outcome of its own. Driven through the reader rather than by hand
	// because that shape is the whole reason the mark belongs on this event.
	codes := make(chan wm.QRChannelItem, 1)
	codes <- wm.QRChannelItem{Event: "err-client-outdated"}
	close(codes)
	go session.readPairingWith(run, codes, nil, false)

	outdated := next(t, session)
	if outdated.Type != protocol.EventSessionClientOutdated {
		t.Fatalf("the pairing published %s, want %s", outdated.Type, protocol.EventSessionClientOutdated)
	}
	if !outdated.Retires {
		t.Error("a pairing WhatsApp refused for this build left the session holding its lease")
	}

	select {
	case emission, open := <-session.Events():
		if open {
			t.Fatalf("the pairing published %s after the refusal, which the mark said was its last",
				emission.Type)
		}
	case <-time.After(200 * time.Millisecond):
	}
}

// A ban and a refused connect reach this session twice while a pairing is running: once
// through the handler and once through the QR channel, which turns them into the
// pairing's own ending. The lease has to go back on the second of the two -- handed back
// on the first, the pairing error and the state that closes it are published by a session
// whose account already belongs to nobody, and the client is left watching a pairing that
// never resolves.
func TestAConnectRefusedMidPairingRetiresOnThePairingsOwnEnding(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "")
	pairCtx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	run := session.startPairing(pairCtx, cancel)

	codes := make(chan wm.QRChannelItem, 1)
	go session.readPairingWith(run, codes, nil, false)

	session.handle(&waEvents.ConnectFailure{Reason: waEvents.ConnectFailureServiceUnavailable})
	refused := next(t, session)
	if refused.Type != protocol.EventSessionConnectFailure {
		t.Fatalf("the session published %s, want %s", refused.Type, protocol.EventSessionConnectFailure)
	}
	if refused.Retires {
		t.Error("the refused connect finished the session while its pairing still had two events to publish")
	}

	// whatsmeow's own answer to a connect it refused mid-pairing: the channel calls it an
	// unexpected event and closes on it.
	codes <- wm.QRChannelItem{Event: "err-unexpected-state"}
	close(codes)

	failed := next(t, session)
	if failed.Type != protocol.EventPairingError {
		t.Fatalf("the pairing published %s, want %s", failed.Type, protocol.EventPairingError)
	}
	if failed.Retires {
		t.Error("the pairing's own outcome finished the session, leaving nothing to publish the state")
	}

	closed := next(t, session)
	if closed.Type != protocol.EventSessionState {
		t.Fatalf("the pairing published %s last, want %s", closed.Type, protocol.EventSessionState)
	}
	if !closed.Retires {
		t.Error("a pairing that ended on a connect WhatsApp refused left the session holding its lease")
	}
}

// The handler and the pairing reader are two goroutines publishing into the same queue,
// and only one of them can carry the mark that says the session is finished with. A
// pairing that ends between the handler's question and the handler's own event would
// publish its closing state -- marked, because the session is already terminal -- ahead
// of an event that is then last and unmarked, and the account can go back before the
// reason it went back is out.
func TestAnOutcomeRacingAPairingsEndingLetsThePairingCarryTheMark(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "")

	// A pairing in the middle of ending, which is what holds this lock and nothing else
	// does: the run is already cleared and the events that close it are not out yet.
	session.pairingMu.Lock()
	defer session.pairingMu.Unlock()

	session.handle(&waEvents.ConnectFailure{Reason: waEvents.ConnectFailureServiceUnavailable})

	refused := next(t, session)
	if refused.Type != protocol.EventSessionConnectFailure {
		t.Fatalf("the session published %s, want %s", refused.Type, protocol.EventSessionConnectFailure)
	}
	if refused.Retires {
		t.Error("a refused connect took the mark from a pairing that was already publishing its own ending")
	}
}

// A dial that failed ends the pairing from a path of its own, detached from the command
// that started it, and publishes the same closing state every other ending publishes. The
// event that says WhatsApp refused the connection reaches the handler at the same time,
// and with a pairing running it is not the one that can carry the mark: if this ending
// does not carry it either, nothing does, and the account is held by an instance with
// nothing left to try.
func TestAPairingGivenUpOnAfterARefusedConnectFinishesTheSession(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "")
	pairCtx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	run := session.startPairing(pairCtx, cancel)

	session.handle(&waEvents.ConnectFailure{Reason: waEvents.ConnectFailureServiceUnavailable})
	refused := next(t, session)
	if refused.Type != protocol.EventSessionConnectFailure {
		t.Fatalf("the session published %s, want %s", refused.Type, protocol.EventSessionConnectFailure)
	}
	if refused.Retires {
		t.Error("the refused connect finished the session while its pairing had still to end")
	}

	session.abandonPairing(run, session.current(), "connect_failed", errors.New("dial refused"))

	failed := next(t, session)
	if failed.Type != protocol.EventPairingError {
		t.Fatalf("the pairing published %s, want %s", failed.Type, protocol.EventPairingError)
	}
	closed := next(t, session)
	if closed.Type != protocol.EventSessionState {
		t.Fatalf("the pairing published %s last, want %s", closed.Type, protocol.EventSessionState)
	}
	if !closed.Retires {
		t.Error("a pairing given up on after a connect WhatsApp refused left the session holding its lease")
	}
}

// The operator can replace a pairing while the one before is still reading its channel,
// and a refusal that arrives then belongs to the attempt they left. Marking the session
// finished with on it marks the attempt that is running now, and nothing clears that: the
// replacement's own connect came before the mark, so a pairing that goes on to succeed
// would be handed over on the strength of an answer about the attempt it replaced.
func TestARefusalForAnAttemptTheOperatorReplacedFinishesNothing(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "")
	leftCtx, cancelLeft := context.WithCancel(t.Context())
	t.Cleanup(cancelLeft)
	left := session.startPairing(leftCtx, cancelLeft)

	// The operator's corrected attempt, which is now the one the session is on.
	nextCtx, cancelNext := context.WithCancel(t.Context())
	t.Cleanup(cancelNext)
	session.startPairing(nextCtx, cancelNext)

	session.outdatedPairing(left)

	if session.Finished() != 0 {
		t.Error("a refusal for the attempt the operator left finished the one that replaced it")
	}
	select {
	case emission, open := <-session.Events():
		if open {
			t.Fatalf("the session published %s for an attempt the operator had already replaced", emission.Type)
		}
	case <-time.After(200 * time.Millisecond):
	}
}

// A connect refused before it dialled anything -- a resume on a session that never
// paired, a code pairing with no number -- takes the guard down on its way in and puts it
// back on its way out. The session's own giving-up goes with it: without that, a command
// that changed nothing leaves a session that looks as though it has something to try, so
// the account is never handed back and the instance renews a socket that is down for good.
func TestAConnectRefusedBeforeItDialledLeavesTheGivingUpStanding(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "")

	session.transition.Lock()
	session.refuseLateConnect()
	session.markTerminal()
	session.transition.Unlock()
	gaveUp := session.Finished()
	if gaveUp == 0 {
		t.Fatal("the session did not record the giving-up the test set up")
	}

	// A resume on a session that never paired, which is refused before anything is dialled.
	if err := session.Connect(t.Context(), engine.ConnectRequest{Pairing: "resume"}); err == nil {
		t.Fatal("a resume on a session that never paired was accepted")
	}

	if session.Finished() != gaveUp {
		t.Errorf("the session reports giving-up %d after a connect that changed nothing, want %d",
			session.Finished(), gaveUp)
	}
}

// The guard and the session's own giving-up come down together, in the step that takes
// them down. Read separately by the caller, a giving-up landing in between is taken down
// by this and reported to nobody: the connect that took it down is then refused before it
// dials anything, has nothing to put back, and the account is held by an instance with a
// socket that is down for good.
func TestTheGuardComesDownWithWhateverGivingUpItFinds(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "")

	session.transition.Lock()
	session.markTerminal()
	session.transition.Unlock()

	_, gaveUp := session.dropHangUp()
	if gaveUp != session.givenUp {
		t.Fatalf("the guard came down reporting giving-up %d, want %d", gaveUp, session.givenUp)
	}
	if session.Finished() != 0 {
		t.Fatal("the guard came down and left the giving-up standing")
	}

	// And nothing to report when there was nothing to take down.
	if _, gaveUp := session.dropHangUp(); gaveUp != 0 {
		t.Fatalf("the guard came down reporting giving-up %d on a session that had none", gaveUp)
	}
}

// A connect takes the session's giving-up down on its way in and then waits for the lock a
// pairing starts under. The attempt it replaces can report a build WhatsApp will not talk
// to in that gap: it takes the same lock, finds its own run still current because the
// replacement has not started yet, and gives up on the session again. Nothing would then
// take that down -- the connect is already past the place where it does -- so the account
// is handed over on an answer about the attempt that was replaced, however the one that is
// running now ends.
func TestAPairingStartingUndoesTheGivingUpOfTheAttemptItReplaces(t *testing.T) {
	t.Parallel()

	session, _ := newTestSession(t, "")
	leftCtx, cancelLeft := context.WithCancel(t.Context())
	t.Cleanup(cancelLeft)
	left := session.startPairing(leftCtx, cancelLeft)

	// The attempt on its way out, reporting the build while it is still the current one.
	session.outdatedPairing(left)
	if session.Finished() == 0 {
		t.Fatal("the attempt on its way out did not give up on the session, so there is nothing to undo")
	}
	if outdated := next(t, session); outdated.Type != protocol.EventSessionClientOutdated {
		t.Fatalf("the attempt published %s, want %s", outdated.Type, protocol.EventSessionClientOutdated)
	}

	// The operator's corrected attempt, starting into it.
	nextCtx, cancelNext := context.WithCancel(t.Context())
	t.Cleanup(cancelNext)
	session.startPairing(nextCtx, cancelNext)

	if session.Finished() != 0 {
		t.Fatal("a pairing started with the giving-up of the attempt it replaced still standing")
	}
}

// The operator changing their mind, which is not an error: they switched from the QR to
// a code, or hit connect again on a screen whose code had visibly run out. The attempt in
// flight holds a live socket, and whatsmeow will not open a second pairing channel on one
// -- `GetQRChannel must be called before connecting` -- so the request came back as "the
// connector could not carry out the command" for as long as the old codes had left.
func TestAPairingInFlightIsReplacedRatherThanRefused(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name, pairing string
		replaced      bool
	}{
		{"asking for a QR", "qr", true},
		// A resume carries on with credentials that already exist. Tearing a live pairing
		// down for one would have a client's periodic reconnect cancel an operator's scan.
		{"asking to resume", "resume", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			session, _ := newTestSession(t, "")
			cancelled := false
			run := session.startPairing(t.Context(), func() { cancelled = true })

			if tc.pairing != "resume" {
				session.replacePairing()
			}

			if session.pairingActive() == tc.replaced {
				t.Fatalf("a pairing is active=%v after asking for %q", session.pairingActive(), tc.pairing)
			}
			if cancelled != tc.replaced {
				t.Fatalf("the attempt in flight was cancelled=%v, want %v", cancelled, tc.replaced)
			}
			if tc.replaced && !session.isStale() {
				// tearDownPairing marks it, and the next connect is what rebuilds the
				// client. Without the mark the fresh pairing opens on the socket that was
				// just torn down.
				t.Fatal("the session was not marked for a fresh client")
			}
			_ = run
		})
	}
}

// The seam #190 is about, at the layer the engine owns. A client asked for group traffic,
// the instance running the account went away, and the instance that comes after has one
// place to learn what was asked for: the record this connect leaves. Without the
// subscription in it, the account comes back open and every group notification WhatsApp
// sends is acknowledged and published nowhere -- an inbox that looks connected and is
// deaf to half its conversation.
func TestAResumedSessionStillHasTheGroupsItAskedFor(t *testing.T) {
	t.Parallel()

	session, container := newTestSession(t, "5511999990001")
	// The record is written a layer up since #266, and what this test is about is the
	// other end of it: what an instance that comes after makes of the row. Written here
	// rather than reached through a connect, so the subject stays the reading.
	if err := container.For(session.sid).PutDesiredConnected(t.Context(), store.Wants{Groups: true}); err != nil {
		t.Fatalf("record the request for groups: %v", err)
	}
	if err := session.Connect(t.Context(), engine.ConnectRequest{Pairing: "resume", Groups: true}); err != nil {
		t.Fatalf("the connect that asks for groups: %v", err)
	}
	sid := session.sid
	if err := session.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// The instance that comes after, on the same store and the same account, opening the
	// session the way the manager does.
	scoped := container.For(sid)
	device, err := scoped.Device(t.Context())
	if err != nil {
		t.Fatalf("Device: %v", err)
	}
	resumed := newSession(t.Context(), sid, wm.NewClient(device, nil), scoped, MediaOptions{},
		nil,
		zerolog.Nop(), newLibraryLogger(zerolog.Nop(), sid))
	t.Cleanup(func() { _ = resumed.Close() })

	// What the sweep reads and what it synthesises from it, spelled out here because the
	// two halves live in internal/app and internal/session and this is the third.
	wanted, err := container.Wanted(t.Context())
	if err != nil {
		t.Fatalf("Wanted: %v", err)
	}
	if len(wanted) != 1 {
		t.Fatalf("the sweep would bring back %v, so there is nothing to resume with", wanted)
	}
	if err := resumed.Connect(t.Context(), engine.ConnectRequest{
		Pairing: "resume", Groups: wanted[0].Groups,
	}); err != nil {
		t.Fatalf("the connect the sweep synthesises: %v", err)
	}
	resumed.setConnected(true)

	resumed.handle(&waEvents.GroupInfo{
		JID:  waTypes.NewJID(theGroup, waTypes.GroupServer),
		Name: &waTypes.GroupName{Name: "Equipe fazer.ai"},
	})

	if queued := len(resumed.inbox); queued == 0 {
		t.Fatal("the resumed session published nothing for a group change: it came back deaf to the subscription its client had asked for")
	}
}

// And the other half of it: a client that connects without groups is not given them back
// by a resume. Recording the request is only half a fix if what is recorded is a constant.
func TestAResumedSessionDoesNotGainGroupsNobodyAskedFor(t *testing.T) {
	t.Parallel()

	session, container := newTestSession(t, "5511999990001")
	// Written here for the same reason as above: the row is this test's given, and who
	// writes it is a layer up since #266. A constant would defeat the point, so it is
	// written from the same absence the connect below carries.
	if err := container.For(session.sid).PutDesiredConnected(t.Context(), store.Wants{}); err != nil {
		t.Fatalf("record the request for direct chats only: %v", err)
	}
	if err := session.Connect(t.Context(), engine.ConnectRequest{Pairing: "resume"}); err != nil {
		t.Fatalf("the connect that asks for direct chats only: %v", err)
	}

	wanted, err := container.Wanted(t.Context())
	if err != nil {
		t.Fatalf("Wanted: %v", err)
	}
	if len(wanted) != 1 {
		t.Fatalf("the sweep would bring back %v", wanted)
	}
	if wanted[0].Groups {
		t.Fatal("a session would be resumed with group conversation its client never asked for")
	}
}

// A connect this build refuses records nothing, which is what keeps a refusal from
// becoming a permanent one. The sweep synthesises its own connect from this record, so a
// record left behind by a request the session rejected would be replayed on every pass:
// the account would be taken, refused, and dropped into the backoff, over and over, with
// the client seeing an inbox that never comes up.
//
// It holds because every refusal above is taken before the session changes anything, and
// this is the test that says so out loud: what protects the sweep is an ordering, and an
// ordering is a thing a later edit moves without noticing.
func TestAConnectThisBuildRefusesIsNotSomethingToResume(t *testing.T) {
	t.Parallel()

	for name, request := range map[string]engine.ConnectRequest{
		"proxy":   {Pairing: "resume", Groups: true, Proxy: &engine.ProxyRequest{URL: "ftp://127.0.0.1:21"}},
		"pairing": {Pairing: "telepathy", Groups: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			session, container := newTestSession(t, "5511999990001")
			if err := session.Connect(t.Context(), request); err == nil {
				t.Fatalf("the connect carrying %s was accepted", name)
			}
			wanted, err := container.Wanted(t.Context())
			if err != nil {
				t.Fatalf("Wanted: %v", err)
			}
			if len(wanted) != 0 {
				t.Fatalf("a refused connect left %v for the sweep to bring back and be refused again", wanted)
			}
		})
	}
}

// The group subscription a resumed session carries is not remembered, it is rebuilt: the
// sweep reads `container.Wanted()`, synthesises a `ConnectRequest` from the row, and
// `Connect` calls `setGroups` with what the row said. Every filter below asks
// `wantsGroups()` on the far side of that chain.
//
// What each of them has on its own is a test that it reads the field, and the field has
// one writer. That closes by reading code: it says the filter would answer correctly if
// the chain put the right value there, and says nothing about the chain. #190 measured
// three of the filters live after a fall and left the rest, and the two the call path
// added in #220 arrived after the issue was written -- which is the whole reason the
// fence at the bottom of this file exists rather than a list somebody keeps up to date.

// resumedDoor is one filter, and the stimulus that goes through it.
type resumedDoor struct {
	// door is the method whose `wantsGroups()` the stimulus crosses. The fence holds this
	// against the source, so a name that stops existing fails rather than quietly
	// covering nothing.
	door string
	// definition is the contract shape the payload is held to, so a row proves the event
	// a client actually validates and not merely that something came out.
	definition string
	want       protocol.EventType
	// give runs the stimulus and answers what the session told WhatsApp.
	give func(*Session) bool
	// quiet answers "did this filter hold?" for a session that did not ask for groups, and
	// it is a different question per route. Reading Events() for all of them is a measured
	// false negative: a placeholder parked in `awaited` and a presence parked on the board
	// have published nothing yet and never will, so a build with the filter deleted looks
	// exactly like a build with it intact.
	quiet func(*Session) (held int, where string)
	// carries holds the payload to what the event is ABOUT, and not only to its type and
	// the contract's shape. Without it a build that published the right kind of event for
	// the wrong group, the wrong message or the wrong presence state keeps every row
	// green: a schema catches a field that went missing, never a field that is wrong.
	carries func(*testing.T, map[string]any)
	// answers is what the door tells WhatsApp once the event is out, and it is not the
	// same for all of them. An inbound message and its receipt withhold the
	// acknowledgement until the event is known to have been delivered -- invariant 4,
	// losing Redis costs a redelivery and never a message -- and nothing in a unit test
	// confirms that delivery, so those two answer no here and would answer yes in a
	// deployment. The rest acknowledge on the spot, because WhatsApp does not redeliver a
	// call, a presence or a group notification worth waiting for.
	//
	// Three values and not a bool, because the zero value of a bool is one of the two
	// real answers: a row added without thinking about this would claim the door holds
	// the acknowledgement back, and for a future message-shaped door that claim is true
	// by accident and the row goes green without anybody having decided it.
	answers doorAnswer
}

// doorAnswer is what a door tells WhatsApp, with a zero value that is neither.
type doorAnswer int

const (
	answerUndecided doorAnswer = iota
	answersYes
	answersNo
)

// answerOf reads a handler's bool back as one of the two decided answers, so a failure
// says what happened in the same words the row says what it wanted.
func answerOf(acknowledged bool) doorAnswer {
	if acknowledged {
		return answersYes
	}
	return answersNo
}

func (a doorAnswer) String() string {
	switch a {
	case answersYes:
		return "acknowledged"
	case answersNo:
		return "left for redelivery"
	default:
		return "undecided"
	}
}

// inTheGroup fails unless the payload puts the event in the group the stimulus named, at
// `path` (a chain of object keys).
func inTheGroup(t *testing.T, payload map[string]any, path ...string) {
	t.Helper()

	at := any(payload)
	for _, key := range path {
		object, ok := at.(map[string]any)
		if !ok {
			t.Fatalf("looked for %v in the payload and %q is not an object: %v", path, key, at)
		}
		at = object[key]
	}
	address, ok := at.(map[string]any)
	if !ok {
		t.Fatalf("the payload carries no address at %v: %v", path, at)
	}
	if address["id"] != theGroup || address["kind"] != "group" {
		t.Errorf("the event is about %v, and the stimulus was about group %s", address, theGroup)
	}
}

// field walks the same way and answers one leaf.
func field(t *testing.T, payload map[string]any, path ...string) any {
	t.Helper()

	at := any(payload)
	for _, key := range path {
		object, ok := at.(map[string]any)
		if !ok {
			t.Fatalf("looked for %v in the payload and %q is not an object: %v", path, key, at)
		}
		at = object[key]
	}
	return at
}

// inboxIsEmpty is the instrument for the routes that publish straight away. The forwarder
// is parked before the stimulus, so the inbox is where an emission stops.
func inboxIsEmpty(s *Session) (held int, where string) { return len(s.inbox), "queued on the inbox" }

// boardIsEmpty is the presence route: a chat presence is held per chat and handed on from
// there, so it reaches the board before it reaches the inbox.
func boardIsEmpty(s *Session) (held int, where string) {
	s.boardMu.Lock()
	defer s.boardMu.Unlock()
	return len(s.board), "waiting on the presence board"
}

// awaitedIsEmpty is the unreadable route, and it is the one that proved the point.
// `awaitOrPublish` parks the placeholder until the real message turns up, so with the
// window still open nothing has been published and nothing ever will be if the window
// closes quietly. Measured: with the filter deleted and the inbox as the instrument, the
// row stays green.
func awaitedIsEmpty(s *Session) (held int, where string) {
	s.awaitedMu.Lock()
	defer s.awaitedMu.Unlock()
	return len(s.awaited), "parked as an unreadable message waiting for the real one"
}

func resumedDoors() []resumedDoor {
	return []resumedDoor{
		{
			door: "receive",
			// Held back until the event is known to have been delivered.
			answers: answersNo,
			carries: func(t *testing.T, payload map[string]any) {
				inTheGroup(t, payload, "message", "chat")
				if got := field(t, payload, "message", "id"); got != "3EB0GROUPRESUME" {
					t.Errorf("published %v as the message that arrived", got)
				}
			},
			quiet:      inboxIsEmpty,
			definition: "event_message_received",
			want:       protocol.EventMessageReceived,
			give: func(s *Session) bool {
				event := textMessage("3EB0GROUPRESUME", "bom dia, time")
				event.Info.Chat = groupJID()
				event.Info.Sender = someone("5511999990002")
				event.Info.IsGroup = true
				event.Message = &waE2E.Message{Conversation: proto.String("bom dia, time")}
				return s.handle(event)
			},
		},
		{
			// The filter a group message that cannot be decrypted goes through, which is a
			// different function from the one above and the reason the issue counted it
			// separately: nothing about `receive` being covered says this one is.
			door:    "unreadable",
			answers: answersYes,
			carries: func(t *testing.T, payload map[string]any) {
				inTheGroup(t, payload, "message", "chat")
				// The word the issue names: a message nothing could read is a bubble
				// saying so, not a message with a body.
				if got := field(t, payload, "message", "content", "type"); got != "unsupported" {
					t.Errorf("a message nobody could read was published as %v", got)
				}
			},
			quiet:      awaitedIsEmpty,
			definition: "event_message_received",
			want:       protocol.EventMessageReceived,
			give: func(s *Session) bool {
				return s.handle(&waEvents.UndecryptableMessage{
					Info: waTypes.MessageInfo{
						ID:        "3EB0UNREADABLERESUME",
						Timestamp: time.UnixMilli(1755000000000),
						PushName:  "Alice",
						MessageSource: waTypes.MessageSource{
							Chat:    groupJID(),
							Sender:  someone("5511999990002"),
							IsGroup: true,
						},
					},
					IsUnavailable:   true,
					UnavailableType: waEvents.UnavailableType("view_once"),
				})
			},
		},
		{
			door: "receipt",
			// Held back until the event is known to have been delivered.
			answers: answersNo,
			carries: func(t *testing.T, payload map[string]any) {
				inTheGroup(t, payload, "chat")
				ids, _ := payload["message_ids"].([]any)
				if len(ids) != 1 || ids[0] != "3EB0GROUPRESUME" {
					t.Errorf("the receipt turned the tick on %v", payload["message_ids"])
				}
			},
			quiet:      inboxIsEmpty,
			definition: "event_message_receipt",
			want:       protocol.EventMessageReceipt,
			give: func(s *Session) bool {
				return s.handle(&waEvents.Receipt{
					MessageSource: waTypes.MessageSource{
						Chat:    groupJID(),
						Sender:  someone("5511999990002"),
						IsGroup: true,
					},
					MessageIDs: []string{"3EB0GROUPRESUME"},
					Timestamp:  time.UnixMilli(1755440000123),
					Type:       waTypes.ReceiptTypeRead,
				})
			},
		},
		{
			door:    "chatPresence",
			answers: answersYes,
			carries: func(t *testing.T, payload map[string]any) {
				inTheGroup(t, payload, "chat")
				if got := payload["state"]; got != "composing" {
					t.Errorf("somebody typing in the group was published as %v", got)
				}
				// The participant and not the group: a presence keyed by the chat alone
				// would put "somebody is typing" in the conversation with nobody's name on
				// it, and the group is the chat, never the one who typed.
				if got := field(t, payload, "sender", "phone"); got != "5511999990002" {
					t.Errorf("published %v as whoever is typing in the group", got)
				}
			},
			quiet:      boardIsEmpty,
			definition: "event_chat_presence",
			want:       protocol.EventChatPresence,
			give: func(s *Session) bool {
				return s.handle(&waEvents.ChatPresence{
					MessageSource: waTypes.MessageSource{
						Chat:    groupJID(),
						Sender:  someone("5511999990002"),
						IsGroup: true,
					},
					State: waTypes.ChatPresenceComposing,
					Media: waTypes.ChatPresenceMediaText,
				})
			},
		},
		{
			// The weakest of the three the issue named: `joinedAGroup` is a function of
			// its own, and nothing -- live or in unit -- had ever crossed this line with a
			// subscription that came back from a resume.
			door:    "joinedAGroup",
			answers: answersYes,
			carries: func(t *testing.T, payload map[string]any) {
				inTheGroup(t, payload, "info", "group")
				if got := field(t, payload, "info", "subject"); got != "Equipe fazer.ai" {
					t.Errorf("published %v as the subject of the group the account joined", got)
				}
			},
			quiet:      inboxIsEmpty,
			definition: "event_group_joined",
			want:       protocol.EventGroupJoined,
			give: func(s *Session) bool {
				return s.handle(&waEvents.JoinedGroup{
					Reason: "invite",
					GroupInfo: waTypes.GroupInfo{
						JID:              groupJID(),
						GroupName:        waTypes.GroupName{Name: "Equipe fazer.ai"},
						ParticipantCount: 2,
						Participants: []waTypes.GroupParticipant{
							{JID: someone("5511999990001")},
							{JID: someone("5511999990002"), IsAdmin: true},
						},
					},
				})
			},
		},
		{
			// The residue branch, and not the rename the older test sends: a `GroupInfo`
			// carrying only what the contract has no field for leaves `changes` empty and
			// comes out as `group.activity`. The rename exits `groupChanged` by the other
			// arm, so covering it says nothing about this one.
			door:    "groupChanged",
			answers: answersYes,
			carries: func(t *testing.T, payload map[string]any) {
				groups, _ := payload["groups"].([]any)
				if len(groups) != 1 {
					t.Fatalf("named %v as the groups that moved", payload["groups"])
				}
				named, _ := groups[0].(map[string]any)
				if named["id"] != theGroup {
					t.Errorf("named %v as the group that moved", groups[0])
				}
			},
			quiet:      inboxIsEmpty,
			definition: "event_group_activity",
			want:       protocol.EventGroupActivity,
			give: func(s *Session) bool {
				return s.handle(&waEvents.GroupInfo{
					JID:       groupJID(),
					Ephemeral: &waTypes.GroupEphemeral{IsEphemeral: true, DisappearingTimer: 86400},
				})
			},
		},
		{
			// Added by #220, four days after the issue was written, and so absent from its
			// table of six. It is the same filter on the same field, reached from a door
			// nobody had counted.
			door:    "callOffered",
			answers: answersYes,
			carries: func(t *testing.T, payload map[string]any) {
				if got := payload["call_id"]; got != "call-resumed-1" {
					t.Errorf("published %v as the call that is ringing", got)
				}
				// The creator and not the group: `call.offer` carries no group, and whoever
				// rang is what an inbox shows.
				if got := field(t, payload, "from", "phone"); got != theCaller {
					t.Errorf("published %v as whoever rang", got)
				}
			},
			quiet:      inboxIsEmpty,
			definition: "event_call_offer",
			want:       protocol.EventCallOffer,
			give: func(s *Session) bool {
				return s.handle(&waEvents.CallOffer{
					BasicCallMeta: waTypes.BasicCallMeta{
						From:        groupJID(),
						CallCreator: someone(theCaller),
						CallID:      "call-resumed-1",
						Timestamp:   time.UnixMilli(1755440000123),
						GroupJID:    groupJID(),
					},
					CallRemoteMeta: waTypes.CallRemoteMeta{RemotePlatform: "android"},
					Data:           &waBinary.Node{Tag: "offer", Content: []waBinary.Node{{Tag: "audio"}}},
				})
			},
		},
		{
			// A group's history, which a dump carries alongside the direct chats and the
			// subscription decides the same way it decides a live message.
			door: "publishConversation",
			// Answered once the dump is written down, delivered or not: the phone does
			// not announce a dump twice, so the row is what a slice that did not deliver
			// is tried again from.
			answers: answersYes,
			carries: func(t *testing.T, payload map[string]any) {
				inTheGroup(t, payload, "data", "chat")
				messages, _ := field(t, payload, "data", "messages").([]any)
				if len(messages) != 1 {
					t.Errorf("published %v as the group's history", messages)
				}
			},
			quiet:      inboxIsEmpty,
			definition: "event_history_sync",
			want:       protocol.EventHistorySync,
			give: func(s *Session) bool {
				s.setHistory(true)
				group := groupJID().String()
				past := pastText(group, "3EB0HISTORYRESUME", 1754000000, "bom dia, time")
				past.Message.Key.Participant = proto.String(someone("5511999990002").String())
				(&historyBench{dump: dumpOf(waHistorySync.HistorySync_RECENT,
					&waHistorySync.Conversation{ID: proto.String(group), Messages: []*waHistorySync.HistorySyncMsg{past}},
				)}).install(s)
				return s.handle(historyNotification("NOTIFRESUME", waE2E.HistorySyncType_RECENT))
			},
		},
		{
			door:    "callEnded",
			answers: answersYes,
			carries: func(t *testing.T, payload map[string]any) {
				if got := payload["call_id"]; got != "call-resumed-1" {
					t.Errorf("published %v as the call that ended", got)
				}
			},
			quiet:      inboxIsEmpty,
			definition: "event_call_terminate",
			want:       protocol.EventCallTerminate,
			give: func(s *Session) bool {
				return s.handle(&waEvents.CallTerminate{
					BasicCallMeta: waTypes.BasicCallMeta{
						From:        groupJID(),
						CallCreator: someone(theCaller),
						CallID:      "call-resumed-1",
						Timestamp:   time.UnixMilli(1755440000123),
						GroupJID:    groupJID(),
					},
				})
			},
		},
	}
}

// TestEveryGroupDoorOpensForASubscriptionThatCameBackFromAResume crosses each filter with
// the subscription rebuilt the way the sweep rebuilds it, and asserts the type of what
// came out.
//
// The type and not `len(inbox) != 0`, which is what the older test asserts: a session that
// published the wrong event, or that published a `session.state` on its way up, satisfies
// a length and says nothing about which filter opened.
func TestEveryGroupDoorOpensForASubscriptionThatCameBackFromAResume(t *testing.T) {
	t.Parallel()

	for _, door := range resumedDoors() {
		t.Run(door.door, func(t *testing.T) {
			t.Parallel()

			session := resumedGroupSession(t)
			// The placeholder the unreadable route parks waits for the real message before
			// it goes out, and no row here is about that window. Shortened rather than
			// waited out, the way every other test of that path does it.
			session.rerequestWait = 10 * time.Millisecond
			// Off the test's goroutine: the two message routes hold their answer until the
			// event is delivered, and the delivery is this goroutine reading it.
			answered := make(chan bool, 1)
			go func() { answered <- door.give(session) }()
			door.carries(t, published(t, session, door.want, door.definition))
			select {
			case got := <-answered:
				want := door.answers == answersYes
				if got != want {
					t.Errorf("%s %s the group traffic it published, want %s",
						door.door, answerOf(got), door.answers)
				}
			case <-time.After(3 * time.Second):
				t.Fatalf("%s published the event and never answered WhatsApp", door.door)
			}
		})
	}
}

// And the other direction, on the same chain: a session resumed from a row that did not
// ask for groups publishes none of it. Without this, every row above passes on a build
// where `wantsGroups()` is stuck at true, which is the one mutation the positive
// direction cannot see.
func TestNoGroupDoorOpensForASubscriptionThatCameBackWithoutGroups(t *testing.T) {
	t.Parallel()

	for _, door := range resumedDoors() {
		t.Run(door.door, func(t *testing.T) {
			t.Parallel()

			session := resumedSession(t, false)
			// Parked, so the inbox is where an emission stops: waiting a spell on the far
			// end of the forwarder would pass on a loaded machine whether anything was
			// enqueued or not, and that is exactly the case this is here to catch.
			session.picked = make(chan struct{}, 1)
			blockTheForwarder(t, session)
			// Long, and the opposite of the positive direction: a placeholder that got past
			// a deleted filter has to still be parked when the instrument looks, or the
			// row would be reading an empty inbox and calling it a filter that held.
			session.rerequestWait = time.Hour

			// Off the test's goroutine: the same deleted filter leaves the unreadable route
			// sitting out that window, and a direct call would hang the row instead of
			// failing it.
			answered := make(chan bool, 1)
			go func() { answered <- door.give(session) }()
			acknowledged, inTime := false, false
			select {
			case acknowledged = <-answered:
				inTime = true
			case <-time.After(2 * time.Second):
			}

			if held, where := door.quiet(session); held != 0 {
				t.Fatalf("a session resumed without groups left %d thing(s) %s through %s",
					held, where, door.door)
			}
			if !inTime {
				t.Fatalf("%s never came back for group traffic a session without groups has nowhere to put",
					door.door)
			}
			if !acknowledged {
				// Withholding the acknowledgement would have WhatsApp redeliver every
				// group event the account ever gets, for as long as the session is up.
				t.Fatalf("%s left group traffic for WhatsApp to send again, and it carries the same thing again",
					door.door)
			}
		})
	}
}

// resumedGroupSession is groupSession's counterpart for this file: the subscription is not
// set on the session, it is carried through a full round trip of the sweep.
func resumedGroupSession(t *testing.T) *Session {
	t.Helper()

	return resumedSession(t, true)
}

// resumedSession opens an account asking for `groups`, closes it, and brings it back the
// way the manager does: a new handle on the same store, a new session over it, and a
// connect synthesised from what `container.Wanted()` says about the row.
//
// The value under test is never written by this helper as a literal into the thing being
// read. It is written into the table and read back out of it through `Wanted`, so the
// chain this file exercises -- row, sweep, synthesised connect, `wantsGroups()` -- fails
// here rather than being papered over.
//
// Written by hand rather than by the connect, since #266: what the client asked for is
// recorded by the session layer now, and an engine that wrote it was the defect. Who
// writes the row has its own test a layer up; what this helper needs is the row.
func resumedSession(t *testing.T, groups bool) *Session {
	t.Helper()

	session, container := newTestSession(t, "5511999990001")
	if err := container.For(session.sid).PutDesiredConnected(t.Context(), store.Wants{Groups: groups}); err != nil {
		t.Fatalf("record what the client asked for: %v", err)
	}
	// Connected first, so neither connect below dials. A unit test here must never reach a
	// real socket: every filter this file crosses reads `wantsGroups()`, not the state of a
	// socket, and eight websockets to web.whatsapp.com in the pre-push suite is a network
	// dependency bought for nothing.
	session.setConnected(true)
	if err := session.Connect(t.Context(), engine.ConnectRequest{Pairing: "resume", Groups: groups}); err != nil {
		t.Fatalf("the connect that records the subscription: %v", err)
	}
	sid := session.sid
	if err := session.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	scoped := container.For(sid)
	device, err := scoped.Device(t.Context())
	if err != nil {
		t.Fatalf("Device: %v", err)
	}
	resumed := newSession(t.Context(), sid, wm.NewClient(device, nil), scoped, MediaOptions{},
		nil, zerolog.Nop(), newLibraryLogger(zerolog.Nop(), sid))
	t.Cleanup(func() { _ = resumed.Close() })

	wanted, err := container.Wanted(t.Context())
	if err != nil {
		t.Fatalf("Wanted: %v", err)
	}
	if len(wanted) != 1 {
		t.Fatalf("the sweep would bring back %v, so there is nothing to resume with", wanted)
	}
	if wanted[0].Groups != groups {
		t.Fatalf("the row the sweep reads says groups=%v for a session that connected with groups=%v",
			wanted[0].Groups, groups)
	}
	resumed.setConnected(true)
	if err := resumed.Connect(t.Context(), engine.ConnectRequest{
		Pairing: "resume", Groups: wanted[0].Groups,
	}); err != nil {
		t.Fatalf("the connect the sweep synthesises: %v", err)
	}
	// An inbound message waits to hear its event was delivered, and nothing here is going
	// to say so: without this the two message rows sit out the whole minute of the real
	// bound, long after the assertion they exist for has been made. It bounds the
	// acknowledgement and not the publish, which is what every row reads.
	resumed.deliverWait = 50 * time.Millisecond
	// The state the connect itself publishes, read off before the stimulus. Every
	// assertion below is about the next thing out, and a caller that skipped this would
	// be told `session.state` whatever the filter did.
	drain(t, resumed)
	return resumed
}

// doorsThatAreNotFilters names the `wantsGroups()` readers that do not gate traffic on it,
// so the fence below can tell "not covered" from "not a door". Each one needs a reason,
// because the cheap way to make the fence green is to move a name here.
var doorsThatAreNotFilters = map[string]string{
	// Carries the subscription INTO a pairing request rather than filtering anything by
	// it. A resume never reaches it: a session asking for a pairing code has no account to
	// resume. What it must not do is lose the value, and `TestACodeRequestKeepsTheGroupSubscriptionTheClientAskedFor`
	// is what says so.
	"requestCode": "carries the subscription into a pairing request instead of filtering traffic by it",
}

// TestEveryGroupFilterHasARowInTheResumeTable is why this file is a table and not three
// tests. The issue behind it counted six filters; by the time it was picked up there were
// eight, because #220 added two and nothing said so. A list somebody maintains goes stale
// in exactly that way, so the list is read off the source instead.
func TestEveryGroupFilterHasARowInTheResumeTable(t *testing.T) {
	t.Parallel()

	covered := map[string]bool{}
	for _, door := range resumedDoors() {
		if covered[door.door] {
			t.Errorf("%s has two rows in the table", door.door)
		}
		if door.give == nil || door.quiet == nil || door.carries == nil {
			t.Errorf("the row for %s is missing a stimulus, a quiet instrument or a payload check", door.door)
		}
		if door.answers == answerUndecided {
			t.Errorf("the row for %s does not say what the door answers WhatsApp: pick answersYes or answersNo, "+
				"and a message-shaped door holds the acknowledgement back until the event is delivered", door.door)
		}
		covered[door.door] = true
	}

	var uncovered, unknown []string
	for _, reader := range groupFilterReaders(t) {
		switch {
		case covered[reader]:
			delete(covered, reader)
		case doorsThatAreNotFilters[reader] != "":
			continue
		default:
			uncovered = append(uncovered, reader)
		}
	}
	for name := range covered {
		unknown = append(unknown, name)
	}
	sort.Strings(uncovered)
	sort.Strings(unknown)

	if len(uncovered) > 0 {
		t.Errorf("no row crosses %s with a subscription that came back from a resume: "+
			"add one to resumedDoors, or say in doorsThatAreNotFilters why it is not a filter",
			strings.Join(uncovered, ", "))
	}
	if len(unknown) > 0 {
		t.Errorf("resumedDoors names %s, and nothing in this package reads wantsGroups() there: "+
			"the row is covering nothing", strings.Join(unknown, ", "))
	}
}

// groupFilterReaders is every function in the package's production files that calls
// `wantsGroups()`, named by the function it sits in.
//
// The directory and not this file: `wantsGroups()` is a method on a package-scoped type,
// a new door lands in whichever file its event handler lives in, and a fence that parsed
// one file would go green on exactly the addition it exists to catch.
func groupFilterReaders(t *testing.T) []string {
	t.Helper()

	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("read the package directory: %v", err)
	}
	fset := token.NewFileSet()
	seen := map[string]bool{}
	var readers []string
	parsed := 0
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, name, nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		parsed++
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil || fn.Name.Name == "wantsGroups" {
				continue
			}
			ast.Inspect(fn.Body, func(node ast.Node) bool {
				call, ok := node.(*ast.CallExpr)
				if !ok {
					return true
				}
				selector, ok := call.Fun.(*ast.SelectorExpr)
				if !ok || selector.Sel.Name != "wantsGroups" {
					return true
				}
				if !seen[fn.Name.Name] {
					seen[fn.Name.Name] = true
					readers = append(readers, fn.Name.Name)
				}
				return true
			})
		}
	}
	if parsed == 0 {
		t.Fatal("parsed no production file, so this fence is asserting over nothing")
	}
	if len(readers) == 0 {
		t.Fatal("found no caller of wantsGroups() in the package, which cannot be true while the filters exist")
	}
	sort.Strings(readers)
	return readers
}
