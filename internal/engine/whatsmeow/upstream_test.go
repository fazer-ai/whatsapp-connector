package whatsmeow

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// Defects that live in whatsmeow and that this connector cannot work around. CLAUDE.md
// says why none of them is reported upstream from here, and the issue named by each one
// carries the diagnosis with file and line.
//
// The fence is not a test of the connector. It is a tripwire on the pin: it asserts that
// the defect is STILL THERE, so that the day a bump changes it the suite fails and somebody
// re-reads the issue. Without it, "is it fixed yet?" is a question nobody remembers to ask,
// and a bump that silently fixed one would leave the limitation documented as current for
// as long as the note survives.
//
// A failure here is therefore good news, and never a reason to change connector code.
type upstreamDefect struct {
	issue string // where the diagnosis lives
	// module is where file lives, when it is not whatsmeow itself: whatsmeow brings its
	// schema up through go.mau.fi/util, and a defect there is pinned by that module's
	// version, not by whatsmeow's.
	module string
	file   string // relative to the module root
	// stillThere are the fragments the defect is made of. All of them have to be present.
	// Text, not line numbers: the write of #207 moved from line 83 to line 82 between two
	// pins 27 days apart without changing at all.
	stillThere []string
	// inOrder are fragments that have to appear, in this order, inside enclosing. Some
	// defects are not a line but a sequence: #74 is a lock taken BEFORE the context is
	// read, and both lines survive a fix that swaps them, so presence alone would call the
	// repaired function defective and keep a limitation documented forever.
	inOrder []string
	// absent is what the fix would add. Checked inside enclosing, so that the same call
	// appearing elsewhere in the file does not read as a repair.
	absent    []string
	enclosing string // the func whose body `absent` is checked against; empty is the whole file
	what      string // what the reader should understand from a failure
	// reliedOn flips what a failure means. Every other entry here describes something
	// broken upstream that this repository works around, so its failure reads "upstream
	// may have fixed it, delete this entry". An entry marked this way is the opposite: a
	// property upstream has that a fix on this side is built on, whose disappearance
	// breaks us rather than freeing us. Telling a reader to delete the entry would be
	// exactly the wrong instruction.
	reliedOn bool
	// restingOn names what stops working when a relied-on property goes, so the failure
	// points at the code and the prose that have to be re-read rather than at nothing.
	restingOn string
}

var upstreamDefects = []upstreamDefect{
	{
		issue: "fazer-ai/whatsapp-connector#462",
		file:  "store/sqlstore/store.go",
		// The phone's snapshot of the address book is written by upserting every contact it
		// carries and deleting none, so a contact the snapshot leaves out keeps the name the
		// device had. PROTOCOL.md says so of a contact deleted while the device was away long
		// enough for a snapshot, and a pin that starts clearing omitted contacts makes that
		// sentence false.
		stillThere: []string{"query, vars := putContactNamesMassInsertBuilder.Build([1]any{s.JID}, slice)"},
		absent:     []string{"DELETE FROM whatsmeow_contacts"},
		enclosing:  "func (s *SQLStore) PutAllContactNames(",
		what:       "a snapshot of the address book leaving the contacts it omits with their old names",
	},
	{
		issue: "fazer-ai/whatsapp-connector#433",
		file:  "appstate.go",
		// A contact the phone removes from its address book arrives as a REMOVE, and since
		// the pin of #435 whatsmeow dispatches it as a Contact with no action instead of
		// dropping it. That is what lets PROTOCOL.md say a deleted contact goes out with
		// saved_name null: contactChanged reads the name off the action, and no action is
		// no name. Before that pin the REMOVE was dropped and the contract said so.
		inOrder: []string{
			"isContactRemove := mutation.Operation == waServerSync.SyncdMutation_REMOVE && mutation.Index[0] == appstate.IndexContact",
			// The filter that used to drop every REMOVE has to let this one through: a pin
			// that restored a SET-only return before the switch keeps the lines below and
			// dispatches nothing.
			"if mutation.Operation != waServerSync.SyncdMutation_SET && !isContactRemove {\n\t\treturn\n\t}",
			"if isContactRemove {\n\t\t\tact = nil\n\t\t}",
			"eventToDispatch = &events.Contact{JID: jid, Timestamp: ts, Action: act, FromFullSync: fullSync}",
		},
		enclosing: "func (cli *Client) dispatchAppState(",
		what:      "a contact deleted on the phone being dispatched as a Contact with no action",
		reliedOn:  true,
		restingOn: "the deleted-contact sentence of contact.updated in contract/PROTOCOL.md, and " +
			"contactChanged in internal/engine/whatsmeow/contactbook.go",
	},
	{
		issue: "fazer-ai/whatsapp-connector#350",
		file:  "message.go",
		// A dump's message secrets that fail to store are logged and dropped, and the dump
		// is returned as if nothing happened, so a history dump can be receipted with
		// secrets that a later sealed reaction or correction needs gone.
		stillThere: []string{`cli.Log.Errorf("Failed to store message secret keys in history sync: %v", err)`},
		enclosing:  "func (cli *Client) storeHistoricalMessageSecrets(",
		what: "a failure to store a history dump's message secrets being logged and swallowed " +
			"rather than returned to DownloadHistorySync's caller",
	},
	{
		issue:      "fazer-ai/whatsapp-connector#350",
		file:       "message.go",
		stillThere: []string{"doStorage := func(ctx context.Context) {"},
		enclosing:  "func (cli *Client) DownloadHistorySync(",
		what:       "the storage step of a history download having no error to return",
	},
	{
		issue: "fazer-ai/whatsapp-connector#350",
		file:  "message.go",
		// Not a defect. The storage step runs on the caller's context when it is asked to
		// run synchronously, and every write in it is made under that context, which is
		// the only way the witness `handleDump` puts on it sees a write fail. Run on a
		// context of its own, or in the background, and a dump whose secrets were lost is
		// receipted again with the suite green.
		inOrder:   []string{"if synchronousStorage {", "doStorage(ctx)"},
		enclosing: "func (cli *Client) DownloadHistorySync(",
		what:      "the synchronous storage of a history dump running on the caller's context",
		reliedOn:  true,
		restingOn: "the write witness in internal/store/witness.go and its use in handleDump " +
			"(internal/engine/whatsmeow/history.go), which hold back the receipt of a dump " +
			"whose keys did not store",
	},
	{
		issue:     "fazer-ai/whatsapp-connector#350",
		file:      "message.go",
		inOrder:   []string{"err := cli.Store.MsgSecrets.PutMessageSecrets(ctx, secrets)"},
		enclosing: "func (cli *Client) storeHistoricalMessageSecrets(",
		what:      "a history dump's message secrets being stored under the context the storage step was given",
		reliedOn:  true,
		restingOn: "the write witness in internal/store/witness.go and its use in handleDump " +
			"(internal/engine/whatsmeow/history.go)",
	},
	{
		issue: "fazer-ai/whatsapp-connector#180",
		file:  "request.go",
		// Not a defect. The frame `retryFrame` sends again after a drop goes out under the
		// caller's context, which is the one handle this connector has on that resend:
		// `onThisConnection` cancels it when the connection goes, and a resend on a context
		// of its own would write every group change twice again with the suite green.
		inOrder:   []string{"if !cli.WaitForConnection(5 * time.Second) {", "err := sock.SendFrame(ctx, data)"},
		enclosing: "func (cli *Client) retryFrame(",
		what:      "the resend after a drop going out under the caller's context",
		reliedOn:  true,
		restingOn: "onThisConnection in internal/engine/whatsmeow/wireonce.go, which keeps a group " +
			"write to the connection it went out on",
	},
	{
		issue:      "fazer-ai/whatsapp-connector#180",
		file:       "socket/noisesocket.go",
		stillThere: []string{"if ctx.Err() != nil {\n\t\treturn ctx.Err()\n\t}"},
		enclosing:  "func (ns *NoiseSocket) SendFrame(",
		what:       "a frame refused, before it is encrypted and written, when its context is done",
		reliedOn:   true,
		restingOn:  "onThisConnection in internal/engine/whatsmeow/wireonce.go",
	},
	{
		issue: "fazer-ai/whatsapp-connector#180",
		file:  "client.go",
		// The socket is gone before anybody hears of the drop, so a write that starts after
		// the drop finds no socket and answers ErrNotConnected -- nothing went out -- rather
		// than being cancelled and answered as one that may have landed.
		inOrder:   []string{"cli.socket = nil", "go cli.dispatchEvent(&events.Disconnected{})"},
		enclosing: "func (cli *Client) onDisconnect(",
		what:      "the socket being cleared before the drop is dispatched",
		reliedOn:  true,
		restingOn: "onThisConnection in internal/engine/whatsmeow/wireonce.go, which reads a " +
			"cancelled write as one that went out",
	},
	{
		issue: "fazer-ai/whatsapp-connector#283",
		file:  "request.go",
		// Not a defect. `retryFrame` watching the caller's context is the single reason a
		// ceiling set on this side reaches the retry at all: the retry's own timer does not
		// exist (the entries below), so `ctx.Done()` is the whole of the remedy. The
		// contract already promises a client that `max_runtime_ms` ends this wait, and
		// without this case that promise would be false with the suite green.
		inOrder:   []string{"case <-ctx.Done():", "return nil, ctx.Err()"},
		enclosing: "func (cli *Client) retryFrame(",
		what: "the retry watching the caller's context, which is what lets a ceiling set " +
			"here end a retry that has no timer of its own",
		reliedOn: true,
		restingOn: "the `sendCeiling` in internal/engine/whatsmeow/send.go and the paragraph " +
			"in contract/PROTOCOL.md that tells a client `max_runtime_ms` reaches this retry",
	},
	{
		issue: "fazer-ai/whatsapp-connector#283",
		file:  "send.go",
		// A send interrupted by the connection dropping is retried, and the retry is handed
		// a zero where every other caller of retryFrame passes a duration. Zero there is not
		// the default: `retryFrame` only builds a timer `if timeout > 0`, so the retry waits
		// on the answer and the context and nothing else. The literal is what is asserted,
		// because a fix is exactly this argument becoming something else.
		stillThere: []string{`cli.retryFrame(ctx, "message send", req.ID, data, respNode, 0)`},
		enclosing:  "func (cli *Client) SendMessage(",
		what: "the retry of an interrupted send being given no timeout, which leaves it " +
			"bounded by the caller's context alone",
	},
	{
		issue:      "fazer-ai/whatsapp-connector#283",
		file:       "sendfb.go",
		stillThere: []string{`cli.retryFrame(ctx, "message send", req.ID, data, respNode, 0)`},
		enclosing:  "func (cli *Client) SendFBMessage(",
		what:       "the same zero timeout on the FB send path",
	},
	{
		issue: "fazer-ai/whatsapp-connector#283",
		file:  "request.go",
		// The other half of the same defect, and the half a fix would most likely touch:
		// the timer is built only for a positive value, so zero switches it off rather
		// than selecting the default the way `sendIQAsync` does a few lines above.
		inOrder:   []string{"if timeout > 0 {", "timeoutChan = time.After(timeout)"},
		enclosing: "func (cli *Client) retryFrame(",
		what:      "zero meaning no timer at all rather than the seventy five second default",
	},
	{
		issue: "fazer-ai/whatsapp-connector#283",
		file:  "request.go",
		// Not a defect, and one of the two things `sendCeiling` counts with. An info query
		// interrupted by a disconnect is sent again, and unlike the message send it is
		// handed `query.Timeout` rather than zero, so a stage is two bounded waits with a
		// reconnect window between them. That is where the 155 seconds per stage in
		// send.go comes from; the first version of that derivation counted one wait per
		// stage and was short by the whole of the second attempt.
		inOrder: []string{
			"if isDisconnectNode(res) {",
			`cli.retryFrame(ctx, "info query", query.ID, data, res, query.Timeout)`,
		},
		enclosing: "func (cli *Client) sendIQ(",
		what: "an interrupted info query being retried once, under the same timeout the " +
			"first attempt had",
		reliedOn:  true,
		restingOn: "the per-stage arithmetic in `sendCeiling`, internal/engine/whatsmeow/send.go",
	},
	{
		issue: "fazer-ai/whatsapp-connector#283",
		file:  "request.go",
		// The other thing it counts with: the retry is one retry. A second disconnect on
		// the same frame gives up instead of going round again, so a stage cannot cost
		// three waits, or ten. If this ever became a loop, `sendCeiling` would start
		// cutting sends the library would have completed, which is the failure this
		// connector least wants to introduce with a ceiling.
		inOrder: []string{
			"if isDisconnectNode(resp) {",
			"not retrying anymore",
			"return nil, &DisconnectedError{",
		},
		enclosing: "func (cli *Client) retryFrame(",
		what:      "the retry being attempted once and not in a loop",
		reliedOn:  true,
		restingOn: "the `4 stages` in `sendCeiling`, internal/engine/whatsmeow/send.go",
	},
	{
		issue: "fazer-ai/whatsapp-connector#49",
		file:  "client.go",
		// A node taken off a connection's queue after that connection closed is dropped
		// rather than handled. This is what closed #49 at the pin of #435: a presence queued
		// behind a slow handler used to be dispatched after the reconnection and published
		// as the new connection's. The check is read before the handler runs, so what is
		// asserted is the order, and the branch has to leave the loop: a pin that logs the
		// cancellation and falls through keeps the other three fragments and dispatches.
		inOrder: []string{
			"case node := <-queue:",
			"if connCtx.Err() != nil {",
			"cli.Log.Debugf(\"Closing handler queue loop before node handling\")\n\t\t\t\treturn\n\t\t\t}",
			"cli.nodeHandlers[node.Tag](evtCtx, node)",
		},
		enclosing: "func (cli *Client) handlerQueueLoop(",
		what:      "a node from a closed connection being dropped before its handler runs",
		reliedOn:  true,
		restingOn: "the presence freshness in internal/engine/whatsmeow/presence.go, which cannot " +
			"tell a node of the old connection from one of the new (#49)",
	},
	{
		issue: "fazer-ai/whatsapp-connector#49",
		file:  "client.go",
		// What #49 still has after the pin of #435. A remote drop clears cli.socket before
		// the automatic reconnect runs, and the connect only waits for the previous handler
		// queue inside `if cli.socket != nil`, so the new connection comes up while a
		// handler the old one had already started may still be running. The queue's
		// check drops what was waiting; it cannot stop what was in flight.
		inOrder: []string{
			"if cli.socket != nil {\n\t\tif !cli.socket.IsConnected() {\n\t\t\tcli.unlockedDisconnect()",
			"cli.handlerQueueWait = closeWait",
		},
		absent:    []string{"<-cli.handlerQueueWait"},
		enclosing: "func (cli *Client) unlockedConnect(",
		what:      "a reconnect after a remote drop not waiting for the handler the old connection was running",
	},
	{
		issue: "fazer-ai/whatsapp-connector#49",
		file:  "client.go",
		// The other half of the same window: the socket is cleared and the reconnect started
		// from the disconnect callback, which is why the connect above finds nil.
		inOrder: []string{
			"cli.socket = nil",
			"go cli.autoReconnect(ctx)",
		},
		enclosing: "func (cli *Client) onDisconnect(",
		what:      "a remote drop clearing the socket before the automatic reconnect, so the reconnect skips the wait",
	},
	{
		issue: "fazer-ai/whatsapp-connector#447",
		file:  "download-to-file.go",
		// An integrity failure ends the host walk where it happened, so a host serving a
		// wrong copy is never followed by one serving the right copy, and the attachment is
		// published as not recoverable. The walk used to go on to the next host for these
		// two errors; when they leave the list, the bad-host-then-good-host test comes back.
		stillThere: []string{
			"errors.Is(err, ErrInvalidMediaEncSHA256) ||",
			"errors.Is(err, ErrInvalidMediaHMAC) ||",
		},
		enclosing: "func (cli *Client) DownloadMediaWithPathToFile(",
		what:      "an integrity failure on one media host ending the download instead of trying the next host",
	},
	{
		issue: "fazer-ai/whatsapp-connector#74",
		file:  "socket/noisesocket.go",
		// The lock comes first and the context is read after it, so the wait for the lock
		// is outside every deadline a caller sets. A fix is the same two lines the other
		// way round, or a lock that takes a context -- and both leave every fragment of
		// this function present, which is why the order is what is asserted.
		inOrder:   []string{"ns.writeLock.Lock()", "if ctx.Err() != nil {"},
		enclosing: "func (ns *NoiseSocket) SendFrame(",
		what: "the write lock being taken before the caller's context is looked at, which " +
			"is what puts the wait for it outside every deadline this connector sets",
	},
	{
		issue: "fazer-ai/whatsapp-connector#290",
		file:  "client.go",
		// The holder. `connect` takes the write lock and runs the whole of the connection
		// under it, and what is inside is the dial and then the handshake. The handshake
		// ends on its own (`NoiseHandshakeResponseTimeout`, twenty seconds); the dial is
		// bounded by the context it is handed, which on the reconnection path is the
		// library's own. So the order is what is asserted: a fix is the dial moved out of
		// the locked section, and that leaves both fragments present.
		inOrder:   []string{"cli.socketLock.Lock()", "cli.unlockedConnect(ctx)"},
		enclosing: "func (cli *Client) connect(",
		what: "the whole of the connection running under the socket write lock, so a dial " +
			"that hangs holds every node writer waiting on the read half",
	},
	{
		issue: "fazer-ai/whatsapp-connector#290",
		file:  "client.go",
		// What is inside the locked body, which is the half the entry above cannot see:
		// `connect` names no network work at all, so a pin that moved the dial out of
		// `unlockedConnect` would leave that entry green while the sentence it asserts --
		// a dial holds the lock -- had stopped being true. Both halves are named because
		// both are held: the handshake ends on its own at twenty seconds, and the dial
		// ends on ours (dialceiling.go), so the hold is bounded now rather than absent.
		inOrder:   []string{"fs.Connect(ctx)", "cli.doHandshake(fs,"},
		enclosing: "func (cli *Client) unlockedConnect(",
		what: "the dial and the handshake being the work that runs inside the body the " +
			"write lock holds, which is what makes the hold last as long as they do",
	},
	{
		issue: "fazer-ai/whatsapp-connector#290",
		file:  "client.go",
		// The waiter a send meets first. `sync.RWMutex.RLock` takes no context, so a
		// caller that reaches this with a deadline of its own keeps none of it.
		stillThere: []string{"cli.socketLock.RLock()"},
		// `TryRLock` alone, and not `ctx.Done()`: `retryFrame` below already watches the
		// caller's context for a different reason -- it is the entry two above this one,
		// where that is the good news -- so a fix expressed as "reads the context" cannot
		// be told apart there from what is already true. What a fix to this wait adds is a
		// way to give up on the lock, and that is what is checked.
		absent:    []string{"TryRLock"},
		enclosing: "func (cli *Client) sendNodeAndGetData(",
		what: "the read lock being taken with no context, which is what puts a node write " +
			"outside every deadline this connector sets",
	},
	{
		issue: "fazer-ai/whatsapp-connector#290",
		file:  "request.go",
		// And the one the retry meets, which is the same wait on the path a send takes
		// after a disconnect -- the path #283's ceiling exists to survive.
		stillThere: []string{"cli.socketLock.RLock()"},
		absent:     []string{"TryRLock"},
		enclosing:  "func (cli *Client) retryFrame(",
		what: "the retry waiting for the socket on the same context-free read lock, on the " +
			"path a send takes after the disconnect its ceiling is meant to survive",
	},
	{
		issue: "fazer-ai/whatsapp-connector#280",
		file:  "client.go",
		// Not a defect. A resume whose first dial fails is retried only because this branch
		// hands a retryable failure to the reconnect loop and answers nil, and it runs only
		// with `InitialAutoReconnect`, which `dial` sets for a resume and for nothing else. A pin that stopped
		// dispatching the drop, stopped starting the loop, or went back to returning the
		// error would leave that line setting a field nothing reads, with the suite green.
		inOrder: []string{
			"isRetryableConnectError(err) && cli.InitialAutoReconnect && cli.EnableAutoReconnect {",
			"go cli.dispatchEvent(&events.Disconnected{})",
			"go cli.autoReconnect(ctx)",
			"return nil",
		},
		enclosing: "func (cli *Client) ConnectContext(",
		what: "a retryable failure of the first dial being handed to the reconnect loop, " +
			"announced as a drop, and answered nil",
		reliedOn: true,
		restingOn: "`client.InitialAutoReconnect = retry` in session.go's dial, and the " +
			"account whose resume dial met a network that was away coming back on its own",
	},
	{
		issue: "fazer-ai/whatsapp-connector#280",
		file:  "client.go",
		// What that branch calls retryable. A dial that fails is wrapped in ErrDialFailed
		// (the entry below), which is the case #280 is about: the network or the proxy was
		// away. The network error covers a failure after the socket, in the handshake.
		// The condition as a whole line where the body allows it, so one that grew a clause
		// does not read as the same one.
		stillThere: []string{"\tif exhttp.IsNetworkError(err) {\n", "\treturn errors.Is(err, socket.ErrDialFailed)"},
		enclosing:  "func isRetryableConnectError(",
		what:       "a failed dial and a network error counting as retryable failures of the first dial",
		reliedOn:   true,
		restingOn: "the same line in dial: without it a resume that met a network that was " +
			"away is left adopted and unconnected again",
	},
	{
		issue: "fazer-ai/whatsapp-connector#280",
		file:  "socket/framesocket.go",
		// And the wrapping that makes a failed dial one of those, whatever the error below
		// it was: a refused connection, a proxy that hung up, a name that did not resolve.
		stillThere: []string{"return fmt.Errorf(\"%w: %w\", ErrDialFailed, err)"},
		enclosing:  "func (fs *FrameSocket) Connect(",
		what:       "a websocket dial that failed being reported as ErrDialFailed",
		reliedOn:   true,
		restingOn: "the retry dial turns on for a resume, which only takes failures " +
			"isRetryableConnectError recognises",
	},
	{
		issue: "fazer-ai/whatsapp-connector#90",
		file:  "download-to-file.go",
		// The retry rewinds and writes over the same file without shortening it, so an
		// attempt that returns fewer bytes than the one before leaves that one's tail in
		// place. `Truncate` is what the fix adds, and it already appears twice elsewhere in
		// this file -- the File interface declares it and the HMAC trim calls it -- so
		// checking the file instead of the body would be red on an unfixed pin.
		stillThere: []string{"file.Seek(0, io.SeekStart)"},
		absent:     []string{"Truncate"},
		enclosing:  "func (cli *Client) downloadPossiblyEncryptedMediaWithRetriesToFile(",
		what: "the retry rewinding without shortening the file, which leaves a shorter " +
			"attempt carrying the tail of the one before it",
	},
	{
		issue: "fazer-ai/whatsapp-connector#90",
		file:  "download-to-file.go",
		// Not a defect. Each transfer is one io.Copy into the file, which io.Copy hands to
		// the destination's ReadFrom whole: that call is how eachTransferAnew knows a
		// transfer is starting, from whichever of the two loops. A transfer written any
		// other way would reach the file with nothing emptying it first, and the host walk
		// would announce good files as corrupt again with the suite green.
		stillThere: []string{"n, err := io.Copy(file, io.TeeReader(resp.Body, hasher))"},
		enclosing:  "func (cli *Client) downloadMediaToFile(",
		what:       "each media transfer being one io.Copy into the file it was handed",
		reliedOn:   true,
		restingOn: "eachTransferAnew in internal/engine/whatsmeow/media.go, which empties the " +
			"file in ReadFrom before every transfer",
	},
	{
		issue:  "fazer-ai/whatsapp-connector#278",
		module: "go.mau.fi/util",
		file:   "dbutil/upgrades.go",
		// The Postgres existence checks the version table goes through, asked by table name
		// with no schema condition. A fix is either query growing one, so the literals are
		// what is asserted. The whole file, because they are constants and not a func.
		stillThere: []string{
			`"SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_name=$1)"`,
			`"SELECT EXISTS(SELECT 1 FROM information_schema.columns WHERE table_name=$1 AND column_name=$2)"`,
		},
		what: "the version table's existence being asked of every schema while it is read " +
			"through search_path, which is what refuseAnUnreachableVersionTable in " +
			"internal/store/store.go stands in front of (it goes with this entry)",
	},
}

func TestTheUpstreamDefectsWeLiveWithAreStillThere(t *testing.T) {
	t.Parallel()
	for _, defect := range upstreamDefects {
		t.Run(defect.file+" "+defect.what, func(t *testing.T) {
			t.Parallel()
			source, err := os.ReadFile(filepath.Join(moduleRoot(t, defect.pinnedIn()), defect.file))
			if err != nil {
				t.Fatalf("read %s of the pinned %s: %v", defect.file, defect.pinnedIn(), err)
			}
			body := string(source)
			if defect.enclosing != "" {
				body = funcBody(t, body, defect.enclosing)
			}
			at := 0
			for _, fragment := range defect.inOrder {
				found := strings.Index(body[at:], fragment)
				if found < 0 {
					t.Fatal(whatAFailureMeans(&defect, fragment, "no longer holds, in order,"))
				}
				at += found + len(fragment)
			}
			for _, fragment := range defect.stillThere {
				if !strings.Contains(body, fragment) {
					t.Fatal(whatAFailureMeans(&defect, fragment, "no longer holds"))
				}
			}
			for _, fragment := range defect.absent {
				if strings.Contains(body, fragment) {
					// "may be fixed" rather than anything about locks: this branch is not
					// only about #207 any more, and a message that names the repair it
					// expects reads as nonsense on an entry whose fix is a truncate.
					t.Fatalf("%s now contains %q, which is what a fix would add, so %s "+
						"may be over.\nRe-read %s before trusting it, then delete this entry.",
						defect.where(), fragment, defect.what, defect.issue)
				}
			}
		})
	}
}

// whatAFailureMeans writes the two opposite instructions this table can carry. A defect
// gone is good news and the entry should go with it; a relied-on property gone is the
// opposite, and the reader has to be sent to the code that was built on it instead of
// being told to delete the line that noticed.
func whatAFailureMeans(defect *upstreamDefect, fragment, how string) string {
	if defect.reliedOn {
		return fmt.Sprintf("%s %s %q, and that is not a fix upstream: it is a property this "+
			"repository depends on, namely %s.\nWhat rests on it: %s.\nRe-read %s. Do not "+
			"delete this entry to make the suite green.",
			defect.where(), how, fragment, defect.what, defect.restingOn, defect.issue)
	}
	return fmt.Sprintf("%s %s %q, so %s may be gone.\nThis is not a defect in this "+
		"repository: re-read %s, and if upstream fixed it, delete this entry and the "+
		"limitation it documents.", defect.where(), how, fragment, defect.what, defect.issue)
}

// funcBody returns the text between the opening line and the closing brace in column zero,
// which is what gofmt guarantees for a top-level func. Scoping to the body is what stops a
// lock taken by some other function in the same file from reading as a repair.
func funcBody(t *testing.T, source, signature string) string {
	t.Helper()
	start := strings.Index(source, signature)
	if start < 0 {
		t.Fatalf("the pinned whatsmeow has no %q: the shape this fence describes is gone, "+
			"so re-read the issue rather than adjusting the string", signature)
	}
	rest := source[start:]
	if end := strings.Index(rest, "\n}\n"); end >= 0 {
		return rest[:end]
	}
	return rest
}

// pinnedIn is the module the defect's file belongs to.
func (d *upstreamDefect) pinnedIn() string {
	if d.module == "" {
		return "go.mau.fi/whatsmeow"
	}
	return d.module
}

// where names what a failure is about: the func when there is one, otherwise the file,
// with the module either way so that a reader knows which pin moved.
func (d *upstreamDefect) where() string {
	if d.enclosing == "" {
		return d.pinnedIn() + "/" + d.file
	}
	return d.pinnedIn() + " " + d.enclosing
}

func whatsmeowRoot(t *testing.T) string {
	t.Helper()
	return moduleRoot(t, "go.mau.fi/whatsmeow")
}

func moduleRoot(t *testing.T, module string) string {
	t.Helper()
	out, err := exec.CommandContext(t.Context(), "go", "list", "-m", "-f", "{{.Dir}}", module).Output()
	if err != nil {
		t.Fatalf("locate the pinned %s: %v", module, err)
	}
	dir := strings.TrimSpace(string(out))
	if dir == "" {
		t.Fatalf("the pinned %s has no directory on this machine", module)
	}
	return dir
}
