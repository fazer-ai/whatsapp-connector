package calls

import (
	"errors"
	"regexp"
	"strings"
	"testing"

	"github.com/pion/webrtc/v4"
	"github.com/rs/zerolog"
)

// An answer from the browser that cannot carry a voice both ways is refused before it
// touches the call's peer, and the peer can still take a good one afterwards.
func TestAnAnswerWithoutAVoiceBothWaysLeavesThePeerAsItWas(t *testing.T) {
	t.Parallel()
	m := openMedia(t)
	leg, offer, err := m.Offer(t.Context(), zerolog.Nop())
	if err != nil {
		t.Fatalf("offer: %v", err)
	}
	t.Cleanup(func() { _ = leg.Close() })
	b := newBrowser(t, webrtc.MimeTypeG722)
	good := b.answer(offer)

	drop := func(pattern string) string { return regexp.MustCompile(pattern).ReplaceAllString(good, "") }
	for name, bad := range map[string]string{
		"inactive":       strings.Replace(good, "a=sendrecv", "a=inactive", 1),
		"receive only":   strings.Replace(good, "a=sendrecv", "a=recvonly", 1),
		"send only":      strings.Replace(good, "a=sendrecv", "a=sendonly", 1),
		"no fingerprint": drop(`(?m)^a=fingerprint:.*\r?\n`),
		"no ice-ufrag":   drop(`(?m)^a=ice-ufrag:.*\r?\n`),
		"no ice-pwd":     drop(`(?m)^a=ice-pwd:.*\r?\n`),
		"audio rejected": regexp.MustCompile(`m=audio \d+`).ReplaceAllString(good, "m=audio 0"),
		// Present and malformed: pion commits the answer before it reads this, and
		// refuses it after.
		"a fingerprint with no value": regexp.MustCompile(`(?m)^a=fingerprint:(\S+) \S+`).ReplaceAllString(good, "a=fingerprint:$1"),
		// The direction set for the whole session, and none on the audio.
		"receive only for the session": strings.Replace(strings.Replace(good, "a=sendrecv\r\n", "", 1), "t=0 0\r\n", "t=0 0\r\na=recvonly\r\n", 1),
	} {
		if bad == good {
			t.Fatalf("%s: the edit changed nothing, so the case tests nothing", name)
		}
		if err := leg.Accept(bad); !errors.Is(err, ErrBadSDP) {
			t.Errorf("%s: Accept = %v, want ErrBadSDP", name, err)
		}
	}
	if err := leg.Accept(good); err != nil {
		t.Fatalf("a good answer after the bad ones: %v", err)
	}
	waitConnected(t, leg.pc, b.pc)
}

// A browser that answers a received call in PCMU only is answered in PCMU, the fallback
// the connector offers.
func TestAReceivedCallAnsweredInPCMUIsTaken(t *testing.T) {
	t.Parallel()
	m := openMedia(t)
	leg, offer, err := m.Offer(t.Context(), zerolog.Nop())
	if err != nil {
		t.Fatalf("offer: %v", err)
	}
	t.Cleanup(func() { _ = leg.Close() })
	b := newBrowser(t, webrtc.MimeTypePCMU)
	if err := leg.Accept(b.answer(offer)); err != nil {
		t.Fatalf("a PCMU-only answer was refused: %v", err)
	}
	waitConnected(t, leg.pc, b.pc)
	if got := leg.Codec(); got != webrtc.MimeTypePCMU {
		t.Fatalf("negotiated %q, want PCMU", got)
	}
}

// SDP compares codec names without case: a browser that writes `g722` or `pcmu` is
// answered in it. pion matches the name against the codec table and hands this side the
// table's own spelling, which is what this pins; a pin bump that stopped doing that would
// leave the track unable to bind.
func TestACodecNamedInLowerCaseIsStillTheCodec(t *testing.T) {
	t.Parallel()
	for mime, name := range map[string]string{webrtc.MimeTypeG722: "G722/8000", webrtc.MimeTypePCMU: "PCMU/8000"} {
		t.Run(mime, func(t *testing.T) {
			t.Parallel()
			m := openMedia(t)
			leg, offer, err := m.Offer(t.Context(), zerolog.Nop())
			if err != nil {
				t.Fatalf("offer: %v", err)
			}
			t.Cleanup(func() { _ = leg.Close() })
			b := newBrowser(t, mime)
			answer := b.answer(offer)
			lower := strings.ReplaceAll(answer, name, strings.ToLower(name))
			if lower == answer {
				t.Fatalf("the answer does not name %s, so the case tests nothing:\n%s", name, answer)
			}
			if err := leg.Accept(lower); err != nil {
				t.Fatalf("an answer naming %s in lower case was refused: %v", name, err)
			}
			waitConnected(t, leg.pc, b.pc)
			if got := leg.Codec(); got != mime {
				t.Fatalf("negotiated %q, want %q", got, mime)
			}
		})
	}
}

// An answer takes up the offer's audio only on a port other than zero. pion 4.2.29 answers
// an offer it shares no codec with by rejecting the audio that way, instead of failing.
func TestAnAnswerThatRejectsTheAudioIsNotATakenCall(t *testing.T) {
	t.Parallel()

	const head = "v=0\r\no=- 1 1 IN IP4 0.0.0.0\r\ns=-\r\nt=0 0\r\n"
	for _, tc := range []struct {
		name   string
		answer string
		taken  bool
	}{
		{name: "audio taken", answer: head + "m=audio 9 UDP/TLS/RTP/SAVPF 0\r\nc=IN IP4 0.0.0.0\r\na=sendrecv\r\n", taken: true},
		{name: "audio rejected", answer: head + "m=audio 0 UDP/TLS/RTP/SAVPF 0\r\nc=IN IP4 0.0.0.0\r\na=inactive\r\n"},
		{name: "only video taken", answer: head + "m=video 9 UDP/TLS/RTP/SAVPF 96\r\nc=IN IP4 0.0.0.0\r\n"},
		{name: "not an sdp", answer: "this is not an sdp"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := acceptedAudio(tc.answer)
			if tc.taken && err != nil {
				t.Fatalf("an answer that took the audio was refused: %v", err)
			}
			if !tc.taken && !errors.Is(err, ErrBadSDP) {
				t.Fatalf("acceptedAudio = %v, want ErrBadSDP", err)
			}
		})
	}
}
