package whatsmeow

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/santhosh-tekuri/jsonschema/v6"

	"github.com/fazer-ai/whatsapp-connector/internal/protocol"
)

// A client that validates a media body against the contract before sending it has to be
// told what the connector will refuse, or it learns it from an `invalid_payload` after
// the send. Every field that only some kinds of file have somewhere to put is crossed
// with every kind here, and the schema's verdict has to be the connector's verdict.
//
// The schema is the side that drifted: #430 taught it that a video note carries no
// caption, while a caption on an audio or a sticker, a size on an audio or a document and
// a waveform on anything but an audio all validated and were refused on send.
func TestTheSchemaRefusesTheMediaFieldsTheConnectorRefuses(t *testing.T) {
	t.Parallel()

	path := filepath.Join("..", "..", "..", "contract", "schema", "protocol.schema.json")
	schema, err := jsonschema.NewCompiler().Compile(path + "#/definitions/content_media")
	if err != nil {
		t.Fatalf("compile content_media: %v", err)
	}

	waveform := make([]int, waveformSamples)
	fields := map[string]map[string]any{
		"nothing else":                {},
		"a caption":                   {"caption": "olha"},
		"an empty caption":            {"caption": ""},
		"a size":                      {"width": 640, "height": 480},
		"a waveform":                  {"waveform": waveform},
		"an empty waveform":           {"waveform": []int{}},
		"a voice note":                {"voice_note": true},
		"a voice note with a caption": {"voice_note": true, "caption": "olha"},
		"a video note":                {"video_note": true},
		"view once":                   {"view_once": true},
		"view once with a caption":    {"view_once": true, "caption": "olha"},
		"view once left false":        {"view_once": false},
		"a view-once voice note":      {"view_once": true, "voice_note": true},
		"a view-once opus note":       {"view_once": true, "voice_note": true, "mime": "audio/ogg; codecs=opus"},
		"a view-once mp3 note":        {"view_once": true, "voice_note": true, "mime": "audio/mpeg"},
		"a view-once OGG note":        {"view_once": true, "voice_note": true, "mime": "audio/OGG; codecs=opus"},
		"a view-once bare ogg note":   {"view_once": true, "voice_note": true, "mime": "Audio/Ogg"},
		"a view-once MPEG note":       {"view_once": true, "voice_note": true, "mime": "Audio/MPEG"},
		"a view-once oggx note":       {"view_once": true, "voice_note": true, "mime": "audio/oggx"},
		"a view-once video note":      {"view_once": true, "video_note": true},
	}
	for _, kind := range protocol.AllMediaKinds {
		for name, extra := range fields {
			t.Run(fmt.Sprintf("%s with %s", kind, name), func(t *testing.T) {
				t.Parallel()

				body := map[string]any{
					"type": "media",
					"kind": string(kind),
					"ref":  map[string]any{"kind": "url", "url": "https://example.com/file"},
				}
				for field, value := range extra {
					body[field] = value
				}
				raw, err := json.Marshal(body)
				if err != nil {
					t.Fatalf("marshal: %v", err)
				}

				var decoded any
				if err := json.Unmarshal(raw, &decoded); err != nil {
					t.Fatalf("unmarshal for the schema: %v", err)
				}
				schemaAccepts := schema.Validate(decoded) == nil

				var content mediaContent
				if err := json.Unmarshal(raw, &content); err != nil {
					t.Fatalf("unmarshal for the connector: %v", err)
				}
				_, refusal := planMedia(&content, 1<<30)
				connectorAccepts := refusal == nil

				if schemaAccepts != connectorAccepts {
					t.Fatalf("%s: the schema accepts it is %v and the connector accepts it is %v (refusal: %v)",
						raw, schemaAccepts, connectorAccepts, refusal)
				}
			})
		}
	}
}
