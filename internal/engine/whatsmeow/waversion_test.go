package whatsmeow

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	waStore "go.mau.fi/whatsmeow/store"
	waEvents "go.mau.fi/whatsmeow/types/events"
)

func TestParseVersionReadsWhatWhatsAppWrites(t *testing.T) {
	t.Parallel()

	got, err := ParseVersion(" 2.3000.1057788672 ")
	if err != nil {
		t.Fatalf("ParseVersion: %v", err)
	}
	if want := (WAVersion{2, 3000, 1057788672}); got != want {
		t.Fatalf("read %v, want %v", got, want)
	}
	for _, bad := range []string{"", "2.3000", "2.3000.1.4", "2.x.1", "0.0.0", "2.3000.99999999999", "-2.3000.1"} {
		if _, err := ParseVersion(bad); err == nil {
			t.Errorf("%q was read as a version", bad)
		}
	}
}

func TestNewerThanComparesPartByPart(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		a, b  WAVersion
		newer bool
	}{
		{WAVersion{2, 3000, 2}, WAVersion{2, 3000, 1}, true},
		{WAVersion{2, 3000, 1}, WAVersion{2, 3000, 1}, false},
		{WAVersion{2, 3000, 1}, WAVersion{2, 3000, 2}, false},
		{WAVersion{2, 3001, 0}, WAVersion{2, 3000, 9}, true},
		{WAVersion{3, 0, 0}, WAVersion{2, 3000, 9}, true},
	} {
		if got := newerThan(tc.a, tc.b); got != tc.newer {
			t.Errorf("newerThan(%v, %v) = %v, want %v", tc.a, tc.b, got, tc.newer)
		}
	}
}

// fetches is a Fetch that answers from a script and reports every call.
type fetches struct {
	mu      sync.Mutex
	answers []fetchAnswer
	calls   chan struct{}
}

type fetchAnswer struct {
	version WAVersion
	err     error
}

func newFetches(answers ...fetchAnswer) *fetches {
	return &fetches{answers: answers, calls: make(chan struct{}, 16)}
}

func (f *fetches) fetch(context.Context) (WAVersion, error) {
	f.mu.Lock()
	var answer fetchAnswer
	if len(f.answers) > 0 {
		answer, f.answers = f.answers[0], f.answers[1:]
	} else {
		answer.err = errors.New("no more answers")
	}
	f.mu.Unlock()
	f.calls <- struct{}{}
	return answer.version, answer.err
}

func (f *fetches) wait(t *testing.T) {
	t.Helper()
	select {
	case <-f.calls:
	case <-time.After(5 * time.Second):
		t.Fatal("no fetch happened")
	}
}

func above(embedded WAVersion, by uint32) WAVersion {
	return WAVersion{embedded[0], embedded[1], embedded[2] + by}
}

// A fetch moves the version forward, and never back: one older than what is in use is
// ignored, and a failed one keeps what is known.
func TestUpdateOnlyMovesTheVersionForward(t *testing.T) {
	t.Parallel()

	embedded := waStore.GetWAVersion()
	newer := above(embedded, 10)
	f := newFetches(
		fetchAnswer{version: above(embedded, 0) /* same */},
		fetchAnswer{version: newer},
		fetchAnswer{version: above(embedded, 5) /* older than newer */},
		fetchAnswer{err: errors.New("offline")},
		fetchAnswer{version: WAVersion{2, 2400, 1} /* older than embedded */},
	)
	source := newVersionSource(VersionOptions{Refresh: time.Hour, Fetch: f.fetch}, zerolog.Nop())

	want := []WAVersion{embedded, newer, newer, newer, newer}
	for i, expected := range want {
		source.update(t.Context())
		<-f.calls
		if got := source.version(); got != expected {
			t.Fatalf("after fetch %d the version is %v, want %v", i+1, got, expected)
		}
	}
}

// What a session dials with is the source's version, on a login and on a pairing both.
func TestStampWritesTheVersionIntoBothHandshakes(t *testing.T) {
	t.Parallel()

	newer := above(waStore.GetWAVersion(), 7)
	f := newFetches(fetchAnswer{version: newer})
	source := newVersionSource(VersionOptions{Refresh: time.Hour, Fetch: f.fetch}, zerolog.Nop())
	source.update(t.Context())
	<-f.calls

	for _, pairing := range []bool{false, true} {
		session, _ := newTestSession(t, "5511999990001")
		session.waVersion = source
		client := session.current()
		if !session.adopt(t.Context(), client) {
			t.Fatal("the session would not take its own client back")
		}
		if pairing {
			client.Store.ID = nil
		}

		payload := client.GetClientPayload()
		app := payload.GetUserAgent().GetAppVersion()
		got := WAVersion{app.GetPrimary(), app.GetSecondary(), app.GetTertiary()}
		if got != newer {
			t.Errorf("pairing=%v dialed as %v, want %v", pairing, got, newer)
		}
		if pairing {
			hash := md5.Sum([]byte(newer.String()))
			if !bytes.Equal(payload.GetDevicePairingData().GetBuildHash(), hash[:]) {
				t.Error("a pairing carried the build hash of another version")
			}
		} else if payload.GetDevicePairingData() != nil {
			t.Error("a login carried pairing data")
		}
	}
	// whatsmeow's own base is left as it was: the version is written per connection.
	if base := waStore.BaseClientPayload.GetUserAgent().GetAppVersion().GetTertiary(); base != waStore.GetWAVersion()[2] {
		t.Errorf("the process-wide payload was rewritten to %d", base)
	}
}

// A session with no source, which is every test that is not about this, dials with the
// compiled-in version.
func TestANilSourceDialsWithTheCompiledInVersion(t *testing.T) {
	t.Parallel()

	var source *versionSource
	if got := source.version(); got != waStore.GetWAVersion() {
		t.Fatalf("a nil source answered %v", got)
	}
	source.outdated()
	source.stamp(nil)
}

// A pinned version is the one dialed with, and nothing is fetched.
func TestAPinnedVersionIsNeverFetched(t *testing.T) {
	t.Parallel()

	pinned := WAVersion{2, 3000, 1}
	f := newFetches()
	source := newVersionSource(VersionOptions{Pinned: pinned, Refresh: time.Millisecond, Fetch: f.fetch}, zerolog.Nop())
	source.start()
	source.outdated()
	source.close()

	if got := source.version(); got != pinned {
		t.Fatalf("dialing with %v, want the pinned %v", got, pinned)
	}
	select {
	case <-f.calls:
		t.Fatal("a pinned version was fetched")
	default:
	}
}

// The source fetches before start returns, so the first sessions dial with the current
// version. A 405 inside the minute after a fetch is kept for the end of that minute rather
// than dropped, and one after it fetches at once.
func TestARefusalFetchesAtOnceOrAtTheEndOfTheGap(t *testing.T) {
	t.Parallel()

	embedded := waStore.GetWAVersion()
	f := newFetches(
		fetchAnswer{err: errors.New("offline")},  // at start
		fetchAnswer{version: above(embedded, 3)}, // the deferred refusal
		fetchAnswer{version: above(embedded, 4)}, // a refusal past the gap
	)
	source := newVersionSource(VersionOptions{Refresh: time.Hour, Fetch: f.fetch}, zerolog.Nop())
	var clock sync.Mutex
	now := time.Unix(1_000_000, 0)
	source.now = func() time.Time { clock.Lock(); defer clock.Unlock(); return now }
	asked := make(chan time.Duration, 1)
	fire := make(chan time.Time)
	source.after = func(d time.Duration) <-chan time.Time { asked <- d; return fire }

	source.start()
	defer source.close()
	if len(f.calls) != 1 {
		t.Fatalf("start returned after %d fetches, want the one it waits for", len(f.calls))
	}
	f.wait(t)

	// Inside the gap after the failed fetch: no fetch now, one deferred to the gap's end.
	source.outdated()
	select {
	case wait := <-asked:
		if wait != outdatedGap {
			t.Fatalf("deferred for %s, want the whole gap %s", wait, outdatedGap)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a refusal inside the gap was neither fetched nor deferred")
	}
	if len(f.calls) != 0 {
		t.Fatal("a refusal inside the gap fetched at once")
	}
	clock.Lock()
	now = now.Add(outdatedGap)
	clock.Unlock()
	fire <- now
	f.wait(t)
	waitVersion(t, source, above(embedded, 3))

	// Past the gap: at once.
	clock.Lock()
	now = now.Add(outdatedGap)
	clock.Unlock()
	source.outdated()
	f.wait(t)
	waitVersion(t, source, above(embedded, 4))
}

// A start that runs out of time says so, and says which version it dials with: that line is
// what tells an instance stuck on an old build from one that is following WhatsApp.
func TestAStartThatRunsOutOfTimeSaysWhichVersionItDialsWith(t *testing.T) {
	t.Parallel()

	var out bytes.Buffer
	hang := func(ctx context.Context) (WAVersion, error) {
		<-ctx.Done()
		return WAVersion{}, ctx.Err()
	}
	source := newVersionSource(VersionOptions{Refresh: time.Hour, Fetch: hang}, zerolog.New(&out))
	source.firstTimeout = time.Millisecond
	source.start()
	source.close()

	var line struct {
		Level, Embedded, Error string
		Version                string `json:"wa_version"`
	}
	if err := json.Unmarshal(out.Bytes(), &line); err != nil {
		t.Fatalf("start logged %q, want one line: %v", out.String(), err)
	}
	embedded := waStore.GetWAVersion().String()
	if line.Level != "warn" || line.Version != embedded || line.Embedded != embedded || line.Error == "" {
		t.Fatalf("start logged %q, want a warning with the version in use and the compiled-in %s", out.String(), embedded)
	}
}

// A close that cancels a fetch in flight is not a failure to reach WhatsApp, and is not
// logged as one.
func TestACloseDuringAFetchLogsNothing(t *testing.T) {
	t.Parallel()

	embedded := waStore.GetWAVersion()
	started := make(chan struct{}, 2)
	calls := 0
	fetch := func(ctx context.Context) (WAVersion, error) {
		calls++
		started <- struct{}{}
		if calls == 1 {
			return embedded, nil
		}
		<-ctx.Done()
		return WAVersion{}, ctx.Err()
	}
	var out bytes.Buffer
	source := newVersionSource(VersionOptions{Refresh: time.Hour, Fetch: fetch}, zerolog.New(&out))
	fire := make(chan time.Time, 1)
	fire <- time.Time{}
	source.after = func(time.Duration) <-chan time.Time { return fire }
	source.start()
	<-started
	source.outdated()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("no fetch was in flight to close over")
	}
	source.close()

	if out.Len() != 0 {
		t.Fatalf("a close during a fetch logged %q", out.String())
	}
}

func waitVersion(t *testing.T, source *versionSource, want WAVersion) {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for source.version() != want {
		select {
		case <-deadline:
			t.Fatalf("the version stayed at %v, want %v", source.version(), want)
		case <-time.After(time.Millisecond):
		}
	}
}

// Fetching off (no refresh) asks nobody, which is what keeps engines built in tests off
// the network.
func TestWithoutARefreshNothingIsFetched(t *testing.T) {
	t.Parallel()

	source := newVersionSource(VersionOptions{}, zerolog.Nop())
	source.start()
	source.outdated()
	source.close()
	if source.fetch != nil {
		t.Fatal("a source with no refresh has something to fetch with")
	}
}

// A 405 from WhatsApp, on a connection or on a pairing, tells the source the version it
// dialed with is refused.
func TestARefusedVersionTellsTheSource(t *testing.T) {
	t.Parallel()

	for name, refuse := range map[string]func(*Session){
		"a connection": func(session *Session) { session.handle(&waEvents.ClientOutdated{}) },
		"a pairing":    func(session *Session) { session.outdatedPairing(&pairingRun{}) },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			// Never started, so the kick stays where the loop would read it.
			source := newVersionSource(VersionOptions{Refresh: time.Hour, Fetch: newFetches().fetch}, zerolog.Nop())
			session, _ := newTestSession(t, "5511999990001")
			session.waVersion = source

			refuse(session)
			if len(source.kick) != 1 {
				t.Fatal("the refusal never reached the source")
			}
		})
	}
}

// An engine fetches when it is built, hands its source to every session it opens, and
// stops fetching when it closes.
func TestAnEngineFollowsTheVersionForItsSessions(t *testing.T) {
	t.Parallel()

	newer := above(waStore.GetWAVersion(), 11)
	f := newFetches(fetchAnswer{version: newer})
	waEngine, err := New(openStore(t), Options{Version: VersionOptions{Refresh: time.Hour, Fetch: f.fetch}}, zerolog.Nop())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	f.wait(t)
	if got := waEngine.version.version(); got != newer {
		t.Fatalf("New returned dialing with %v, want the fetched %v", got, newer)
	}

	opened, err := waEngine.Open(t.Context(), "sid-1")
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if session, _ := opened.(*Session); session.waVersion != waEngine.version {
		t.Fatal("a session opened by the engine does not dial with the engine's version")
	}
	if err := waEngine.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	select {
	case <-waEngine.version.done:
	default:
		t.Fatal("the engine closed and its source is still fetching")
	}
}
