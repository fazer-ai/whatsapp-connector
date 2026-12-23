package whatsmeow

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog"
	wm "go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waWa6"
	waStore "go.mau.fi/whatsmeow/store"
)

// WAVersion is a WhatsApp Web version, `2.3000.1057788672` written out. An alias so the
// layers above can carry one without importing whatsmeow.
type WAVersion = waStore.WAVersionContainer

// DefaultVersionRefresh is how often the current WhatsApp Web version is asked for. A new
// one is published weeks before an old one is refused, so an hour is far inside the
// window and costs one small request.
const DefaultVersionRefresh = time.Hour

// VersionOptions is how the engine learns which WhatsApp Web version to say it is.
//
// whatsmeow compiles one version in, and WhatsApp refuses a version it considers too old
// with a 405 on every connect and every pairing. The compiled-in one only moves when the
// pin moves and a release ships, so a build left alone long enough stops connecting at
// all: on 2026-12-07 every native session in the fleet went down at once on a release
// whose pin was three and a half months old. Asking web.whatsapp.com for the current
// version is what the Baileys generation did on every connect, and it keeps a build in
// the air between releases.
//
// The zero value asks nobody and dials with the compiled-in version, which is what a
// test wants: no engine built in a test reaches the network on its own.
type VersionOptions struct {
	// Pinned, when set, is the only version this engine dials with and nothing is
	// fetched. It is the escape hatch for the day the fetched version is the wrong one.
	Pinned waStore.WAVersionContainer
	// Refresh is how often the current version is asked for. Zero turns fetching off.
	Refresh time.Duration
	// Fetch asks for the current version. Nil with a non-zero Refresh is FetchLatestVersion.
	Fetch func(ctx context.Context) (waStore.WAVersionContainer, error)
}

// fetchTimeout bounds one request to web.whatsapp.com. A fetch that hangs must not hold
// the next one back, and the compiled-in version is always there to fall back on.
const fetchTimeout = 20 * time.Second

// initialFetchTimeout bounds the fetch an engine waits for before it opens a session.
const initialFetchTimeout = 5 * time.Second

// outdatedGap is the least time between two fetches that a 405 asks for. Every session in
// the process is refused at once when WhatsApp retires a version, and one fetch answers
// all of them.
const outdatedGap = time.Minute

// FetchLatestVersion asks web.whatsapp.com for the version its web client runs today.
func FetchLatestVersion(ctx context.Context) (waStore.WAVersionContainer, error) {
	ctx, cancel := context.WithTimeout(ctx, fetchTimeout)
	defer cancel()
	latest, err := wm.GetLatestVersion(ctx, &http.Client{Timeout: fetchTimeout})
	if err != nil {
		return waStore.WAVersionContainer{}, fmt.Errorf("whatsmeow: fetch the current WhatsApp Web version: %w", err)
	}
	return *latest, nil
}

// ParseVersion reads a version written the way WhatsApp writes it, `2.3000.1057788672`.
func ParseVersion(raw string) (waStore.WAVersionContainer, error) {
	parts := strings.Split(strings.TrimSpace(raw), ".")
	if len(parts) != 3 {
		return waStore.WAVersionContainer{}, fmt.Errorf("%q is not a version like 2.3000.1057788672", raw)
	}
	var version waStore.WAVersionContainer
	for i, part := range parts {
		number, err := strconv.ParseUint(part, 10, 32)
		if err != nil {
			return waStore.WAVersionContainer{}, fmt.Errorf("%q is not a version like 2.3000.1057788672", raw)
		}
		version[i] = uint32(number)
	}
	if version.IsZero() {
		return waStore.WAVersionContainer{}, fmt.Errorf("%q is not a version like 2.3000.1057788672", raw)
	}
	return version, nil
}

// newerThan reports whether a is a later version than b.
func newerThan(a, b waStore.WAVersionContainer) bool {
	for i := range a {
		if a[i] != b[i] {
			return a[i] > b[i]
		}
	}
	return false
}

// versionSource is the version every session of one engine dials with.
//
// Applied per connection through the handshake payload rather than with
// store.SetWAVersion, which rewrites package-level values with no lock while other
// sessions are reading them to dial.
type versionSource struct {
	embedded waStore.WAVersionContainer
	current  atomic.Pointer[waStore.WAVersionContainer]
	fetch    func(ctx context.Context) (waStore.WAVersionContainer, error)
	refresh  time.Duration
	log      zerolog.Logger
	now      func() time.Time
	after    func(time.Duration) <-chan time.Time
	// firstTimeout is initialFetchTimeout, on the struct so a test can run it out.
	firstTimeout time.Duration

	kick   chan struct{}
	cancel context.CancelFunc
	done   chan struct{}

	mu        sync.Mutex
	lastFetch time.Time
}

//nolint:gocritic // zerolog.Logger is designed to be copied; every With() returns one by value
func newVersionSource(opts VersionOptions, log zerolog.Logger) *versionSource {
	v := &versionSource{
		embedded:     waStore.GetWAVersion(),
		fetch:        opts.Fetch,
		refresh:      opts.Refresh,
		log:          log.With().Str("sub", "wa_version").Logger(),
		now:          time.Now,
		after:        time.After,
		firstTimeout: initialFetchTimeout,
		kick:         make(chan struct{}, 1),
	}
	start := v.embedded
	switch {
	case !opts.Pinned.IsZero():
		start = opts.Pinned
		v.refresh = 0
		v.log.Warn().Str("wa_version", start.String()).Str("embedded", v.embedded.String()).
			Msg("WhatsApp Web version pinned by WAC_WA_VERSION; not following WhatsApp")
	case v.refresh > 0 && v.fetch == nil:
		v.fetch = FetchLatestVersion
	}
	v.current.Store(&start)
	return v
}

// version is the one a connection starting now dials with.
func (v *versionSource) version() waStore.WAVersionContainer {
	if v == nil {
		return waStore.GetWAVersion()
	}
	return *v.current.Load()
}

// stamp writes the version into a handshake payload whatsmeow built for this connection.
// The payload is a clone of whatsmeow's base, so nothing shared is written.
func (v *versionSource) stamp(payload *waWa6.ClientPayload) {
	if v == nil || payload == nil {
		return
	}
	version := v.version()
	if payload.UserAgent != nil {
		payload.UserAgent.AppVersion = version.ProtoAppVersion()
	}
	if pairing := payload.GetDevicePairingData(); pairing != nil {
		hash := version.Hash()
		pairing.BuildHash = hash[:]
	}
}

// outdated is a session telling the source WhatsApp refused the version it dialed with.
// It asks for a fetch and never waits for one.
func (v *versionSource) outdated() {
	if v == nil || v.refresh <= 0 {
		return
	}
	select {
	case v.kick <- struct{}{}:
	default:
	}
}

// start fetches once before returning, so the first sessions of a restarted instance
// dial with the current version rather than the compiled-in one, and then on every tick
// and every 405, until close. The first fetch is bounded by initialFetchTimeout: an
// instance that cannot reach web.whatsapp.com starts late by that much at most, with the
// version already known.
func (v *versionSource) start() {
	if v.refresh <= 0 {
		return
	}
	first, cancelFirst := context.WithTimeout(context.Background(), v.firstTimeout)
	v.update(first)
	cancelFirst()
	ctx, cancel := context.WithCancel(context.Background())
	v.cancel = cancel
	v.done = make(chan struct{})
	go v.run(ctx)
}

func (v *versionSource) run(ctx context.Context) {
	defer close(v.done)
	ticker := time.NewTicker(v.refresh)
	defer ticker.Stop()
	// deferred is a 405 that arrived inside the gap after a fetch: it is kept for the end
	// of the gap rather than dropped, so a refusal right after a failed fetch still gets
	// one of its own once the gap is over. Nil when nothing waits.
	var deferred <-chan time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			v.update(ctx)
		case <-deferred:
			deferred = nil
			v.update(ctx)
		case <-v.kick:
			if deferred != nil {
				continue
			}
			v.mu.Lock()
			wait := outdatedGap - v.now().Sub(v.lastFetch)
			v.mu.Unlock()
			if wait > 0 {
				deferred = v.after(wait)
				continue
			}
			v.update(ctx)
		}
	}
}

// update fetches and keeps what it got when it is newer than what sessions dial with now.
// A version is never lowered: a fetch that comes back older than the compiled-in one is
// a page that changed shape or a cache, not WhatsApp going backwards.
func (v *versionSource) update(ctx context.Context) {
	v.mu.Lock()
	v.lastFetch = v.now()
	v.mu.Unlock()
	fetched, err := v.fetch(ctx)
	if err != nil {
		// A cancel is the engine closing. A deadline is the first fetch running out of time,
		// and an instance that starts on the compiled-in version has to leave a trace.
		if !errors.Is(ctx.Err(), context.Canceled) {
			v.log.Warn().Err(err).Str("wa_version", v.version().String()).
				Str("embedded", v.embedded.String()).
				Msg("could not fetch the current WhatsApp Web version; dialing with the one already known")
		}
		return
	}
	current := v.version()
	if !newerThan(fetched, current) {
		return
	}
	v.current.Store(&fetched)
	v.log.Info().Str("wa_version", fetched.String()).Str("previous", current.String()).
		Str("embedded", v.embedded.String()).Msg("dialing with a newer WhatsApp Web version")
}

// close stops fetching and waits for a fetch in flight to give up. The fetch honours the
// cancel, and the wait is bounded by the fetch's own timeout all the same, so a request
// that ignores it cannot hold the engine's close.
func (v *versionSource) close() {
	if v.cancel == nil {
		return
	}
	v.cancel()
	timer := time.NewTimer(fetchTimeout)
	defer timer.Stop()
	select {
	case <-v.done:
	case <-timer.C:
		v.log.Warn().Msg("a WhatsApp Web version fetch outlived the engine's close")
	}
}
