package protocol_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/santhosh-tekuri/jsonschema/v6"

	"github.com/fazer-ai/whatsapp-connector/internal/protocol"
)

// contractDir is the language-neutral contract this package binds to. Tests read it
// from disk rather than embedding it so contract/ stays free of Go files: clients
// vendor that directory verbatim and compare checksums.
const contractDir = "../../contract"

func TestVersionMatchesContract(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(contractDir, "PROTOCOL_VERSION"))
	if err != nil {
		t.Fatalf("read PROTOCOL_VERSION: %v", err)
	}
	version, err := strconv.Atoi(strings.TrimSpace(string(raw)))
	if err != nil {
		t.Fatalf("parse PROTOCOL_VERSION: %v", err)
	}
	if version != protocol.Version {
		t.Fatalf("protocol.Version is %d, contract says %d", protocol.Version, version)
	}
}

func TestFixturesValidateAgainstSchema(t *testing.T) {
	for _, kind := range []string{"event", "command"} {
		schema := compile(t, "#/definitions/"+kind)
		for name, fixture := range fixtures(t, kind) {
			t.Run(kind+"/"+name, func(t *testing.T) {
				if err := schema.Validate(fixture); err != nil {
					t.Fatalf("does not validate: %v", err)
				}
			})
		}
	}
}

// Every type in the catalog must have a golden frame. Without this a type can be
// added to the schema and to Go, and never be exercised by either side.
// Per frame type, and only per frame type. What a fixture pins is a shape, so the enums
// a payload can carry are not walked here and are not meant to be: they are held to the
// schema by TestErrorCodesMatchSchema, which is the check that actually catches a
// catalogue drifting from the contract. AGENTS.md used to read as though this test
// covered them, and for as long as it did nobody looked (#70).
// Four of the commands in contract/PROTOCOL.md answer with an array -- `contact.check`,
// `group.list`, `group.participants.update` and both `group.join_requests.*` -- and the
// reply schema admitted only an object or null, so every one of those replies was a frame
// this connector sends and its own contract rejects. A client that validates what it
// receives drops the answer; one that does not carries on, which is why nothing here
// noticed. Replies have no fixtures, so this is what holds the two together.
func TestAReplyMayCarryTheArrayResultTheContractDocuments(t *testing.T) {
	schema := compile(t, "#/definitions/reply")

	for _, reply := range []struct {
		name string
		raw  string
	}{
		{name: "an array, as four commands answer with", raw: `{"v":1,"id":"c1","ok":true,"result":[{"address":{"kind":"phone","id":"5511999990002"},"status":"success","code":null}]}`},
		{name: "an object", raw: `{"v":1,"id":"c1","ok":true,"result":{"url":null}}`},
		{name: "nothing at all", raw: `{"v":1,"id":"c1","ok":true,"result":null}`},
	} {
		t.Run(reply.name, func(t *testing.T) {
			var frame any
			if err := json.Unmarshal([]byte(reply.raw), &frame); err != nil {
				t.Fatalf("parse the reply: %v", err)
			}
			if err := schema.Validate(frame); err != nil {
				t.Fatalf("a reply this connector sends does not validate: %v", err)
			}
		})
	}
}

func TestEveryTypeHasAFixture(t *testing.T) {
	events := typesInFixtures(t, "event")
	for _, known := range protocol.AllEventTypes {
		if !events[string(known)] {
			t.Errorf("event type %q has no fixture", known)
		}
	}
	commands := typesInFixtures(t, "command")
	for _, known := range protocol.AllCommandTypes {
		if !commands[string(known)] {
			t.Errorf("command type %q has no fixture", known)
		}
	}
}

// And the reverse: a fixture whose type this build does not know about means the
// Go catalog is behind the contract.
func TestEveryFixtureTypeIsKnown(t *testing.T) {
	for name := range typesInFixtures(t, "event") {
		if !protocol.EventType(name).Valid() {
			t.Errorf("fixture uses unknown event type %q", name)
		}
	}
	for name := range typesInFixtures(t, "command") {
		if !protocol.CommandType(name).Valid() {
			t.Errorf("fixture uses unknown command type %q", name)
		}
	}
}

// And the schema's own list. A frame type is spelled in three places -- the Go catalog, a
// fixture, and a branch of the union in the schema -- and the two tests above tie the
// first two together. Nothing tied the third: a branch left in the union for a type the
// catalog no longer has is a frame a client's validator accepts and this connector never
// sends, which is exactly the kind of promise fazer-ai/chatwoot#481 took two of out of
// the contract. Both directions, so a type added to Go without a branch fails here rather
// than as a fixture that happens not to validate.
func TestEverySchemaFrameTypeIsInTheCatalog(t *testing.T) {
	catalogs := map[string]map[string]bool{"event": {}, "command": {}}
	for _, event := range protocol.AllEventTypes {
		catalogs["event"][string(event)] = true
	}
	for _, command := range protocol.AllCommandTypes {
		catalogs["command"][string(command)] = true
	}

	for kind, catalog := range catalogs {
		branches := schemaFrameTypes(t, kind)
		for name := range catalog {
			if !branches[name] {
				t.Errorf("%s type %q is in the catalog and has no branch in #/definitions/%s", kind, name, kind)
			}
		}
		for name := range branches {
			if !catalog[name] {
				t.Errorf("#/definitions/%s has a branch for %q, which the catalog does not know", kind, name)
			}
		}
	}
}

// A command fixture carrying reply_to is a golden example of an RPC, so the two ways
// of saying "this command answers" have to agree. Without this, a fixture can promise a
// reply for a command no implementation ever replies to, and the caller hangs until its
// deadline. That is exactly how pairing.request_code shipped wrong.
//
// The deadline is not part of that agreement, and the rule that said it was came along
// for the ride: that same fixture lost both fields in one commit, and the check written
// next to this one read the pair as the point. It is not. Nothing here reads an expiry
// through reply_to -- `expired` refuses a command whose deadline passed before it was
// reached, and `carryOut` runs what it does start under a `context.WithDeadline`, and
// neither looks at where a reply would go. `stillHeard` is the only place that reads
// both, and what it decides is whether spending a refusal would reach anybody.
//
// So a deadline with no reply_to is a coherent frame: "do not start this after that
// instant, and do not let it run past it", from a caller with nowhere to be answered.
// The pairing.request_code fixture is that frame, and it is the one the Chatwoot side
// sends: 300 seconds, and no reply list, because the code arrives as a pairing.code
// event.
func TestReplyToMatchesRPCClassification(t *testing.T) {
	for name, fixture := range fixtures(t, "command") {
		frame, ok := fixture.(map[string]any)
		if !ok {
			t.Fatalf("command fixture %s is not an object", name)
		}
		commandType := protocol.CommandType(frame["type"].(string))
		_, hasReplyTo := frame["reply_to"]

		t.Run(name, func(t *testing.T) {
			if isRPC := protocol.IsRPC(commandType); hasReplyTo != isRPC {
				t.Fatalf("fixture has reply_to=%v but IsRPC(%s)=%v", hasReplyTo, commandType, isRPC)
			}
		})
	}
}

// And one golden frame has to be that shape, or the paragraph above is the only record
// of it and the rule comes back the next time somebody reads the fixtures instead. This
// is what keeps a deadline with no reply_to in the contract clients vendor, so the frame
// the Chatwoot side sends has an example here rather than a comment about one.
func TestACommandFixtureCarriesADeadlineWithNoReplyTo(t *testing.T) {
	for name, fixture := range fixtures(t, "command") {
		frame, ok := fixture.(map[string]any)
		if !ok {
			t.Fatalf("command fixture %s is not an object", name)
		}
		_, hasReplyTo := frame["reply_to"]
		if _, hasDeadline := frame["deadline"]; hasDeadline && !hasReplyTo {
			return
		}
	}
	t.Fatal("no command fixture carries a deadline without a reply_to, so the contract has no example of a caller that bounds a command it is not waiting on")
}

// The other ceiling has to have an example too, and it is the one a reader is most
// likely to get wrong: `max_runtime_ms` without a `deadline` is a caller saying "stop this
// if it hangs" without saying "throw it away if it arrives late", which is exactly what a
// teardown needs and what one field could not express. Without a fixture carrying it, the
// distinction is a paragraph nobody has to keep true.
func TestACommandFixtureCarriesARuntimeCeilingWithNoDeadline(t *testing.T) {
	for name, fixture := range fixtures(t, "command") {
		frame, ok := fixture.(map[string]any)
		if !ok {
			t.Fatalf("command fixture %s is not an object", name)
		}
		_, hasDeadline := frame["deadline"]
		if _, hasCeiling := frame["max_runtime_ms"]; hasCeiling && !hasDeadline {
			return
		}
	}
	t.Fatal("no command fixture bounds how long it may run without also allowing itself to be dropped for arriving late")
}

// The Makefile's contract target has to run this whole package. A -run filter there is
// a list somebody has to remember to extend, and the one that shipped forgot exactly the
// tests that decide what a fixture may look like: the RPC classification and both enum
// checks were outside it, so a fixture that broke them left `make contract` green. The
// CLAUDE.md presents that target as "Contract only", which is where the confidence comes
// from.
func TestTheContractTargetRunsThisWholePackage(t *testing.T) {
	recipe := makefileRecipe(t, "contract")
	if strings.Contains(recipe, "-run") {
		t.Fatalf("the contract target filters which tests it runs (%q), so a contract test outside the filter answers green when it is red", recipe)
	}
	if !strings.Contains(recipe, "./internal/protocol") {
		t.Fatalf("the contract target does not run this package (%q)", recipe)
	}
}

// makefileRecipe returns the command lines of one target, without the leading tabs.
func makefileRecipe(t *testing.T, target string) string {
	t.Helper()

	raw, err := os.ReadFile(filepath.Join("..", "..", "Makefile"))
	if err != nil {
		t.Fatalf("read the Makefile: %v", err)
	}
	var recipe []string
	inside := false
	for _, line := range strings.Split(string(raw), "\n") {
		if strings.HasPrefix(line, target+":") {
			inside = true
			continue
		}
		if !inside {
			continue
		}
		if strings.HasPrefix(line, "\t") {
			recipe = append(recipe, strings.TrimPrefix(line, "\t"))
			continue
		}
		// A conditional inside the recipe is still part of it; anything else at column
		// zero has ended the target.
		if trimmed := strings.TrimSpace(line); trimmed == "" || strings.HasPrefix(trimmed, "ifndef") ||
			strings.HasPrefix(trimmed, "endif") || strings.HasPrefix(trimmed, "#") {
			continue
		}
		break
	}
	if len(recipe) == 0 {
		t.Fatalf("the Makefile has no recipe for %s", target)
	}
	return strings.Join(recipe, "\n")
}

func TestErrorCodesMatchSchema(t *testing.T) {
	var document struct {
		Definitions struct {
			ErrorCode struct {
				Enum []string `json:"enum"`
			} `json:"error_code"`
		} `json:"definitions"`
	}
	read(t, filepath.Join(contractDir, "schema", "protocol.schema.json"), &document)

	known := make([]string, 0, len(protocol.AllErrorCodes))
	for _, code := range protocol.AllErrorCodes {
		known = append(known, string(code))
	}
	if !reflect.DeepEqual(known, document.Definitions.ErrorCode.Enum) {
		t.Fatalf("error codes drifted:\n go:     %v\n schema: %v", known, document.Definitions.ErrorCode.Enum)
	}
}

// Every enum a payload can carry, held to the schema the same way the error codes are.
// A value added to the Go catalogue and not to the schema is a connector sending what
// the client's validator rejects; added to the schema and not to Go, it is a client
// sending what this build refuses to parse. Neither shows up in a fixture, because a
// fixture pins a frame's shape and these are values inside one.
//
// A catalogue is checked against every path the schema spells it out at, not one of
// them. The schema repeats an enum wherever it appears rather than referencing a shared
// definition, so a value added to the event's copy and not the command's would otherwise
// pass here while a client validating a command rejects what this build sends.
func TestPayloadEnumsMatchSchema(t *testing.T) {
	for name, enum := range payloadEnums() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			for _, path := range enum.paths {
				if published := schemaEnum(t, path); !reflect.DeepEqual(enum.known, published) {
					t.Errorf("%s drifted at %v:\n go:     %v\n schema: %v",
						name, path, enum.known, published)
				}
			}
		})
	}
}

// And the reverse, which is what keeps the two lists above honest. Every enum in the
// schema is either compared against a catalogue or named here as one the Go side carries
// as a plain string -- so an enum added to the contract fails this until somebody decides
// which it is, rather than being quietly unchecked. Listing the exceptions by hand is
// what let three of them go unlisted in the first version of this test.
func TestEverySchemaEnumIsAccountedFor(t *testing.T) {
	// Carried as plain strings, with no catalogue to compare. Giving one of these a type
	// in `internal/protocol` means a catalogue, a row above, and a line struck from here.
	unchecked := map[string]bool{
		"definitions/ban/properties/kind":                                               true,
		"definitions/connection_state/properties/connection":                            true,
		"definitions/group_participant/properties/role":                                 true,
		"definitions/group_info/properties/member_add_mode":                             true,
		"definitions/event_session_state/properties/state":                              true,
		"definitions/event_group_updated/properties/changes/properties/member_add_mode": true,
		"definitions/command_session_connect/properties/pairing":                        true,
		"definitions/command_session_wake/properties/desired":                           true,
		"definitions/command_message_mark_read/properties/type":                         true,
		"definitions/command_group_participants_update/properties/action":               true,
		"definitions/command_group_settings_set/properties/setting":                     true,
		"definitions/command_group_join_requests_update/properties/action":              true,
		// Not catalogues but subsets of the media kinds, naming which kinds a field does
		// not travel with. TestTheSchemaRefusesTheMediaFieldsTheConnectorRefuses, in the
		// engine, holds them to what the connector refuses on send.
		"definitions/content_media/allOf/1/if/properties/kind": true,
		"definitions/content_media/allOf/2/if/properties/kind": true,
	}
	// error_code has a comparison of its own, in TestErrorCodesMatchSchema.
	checked := map[string]bool{"definitions/error_code": true}
	for _, enum := range payloadEnums() {
		for _, path := range enum.paths {
			checked[strings.Join(path, "/")] = true
		}
	}

	for _, path := range schemaEnumPaths(t) {
		if !checked[path] && !unchecked[path] {
			t.Errorf("the schema has an enum at %q that no catalogue is compared against "+
				"and nothing lists as unchecked", path)
		}
	}
	for path := range unchecked {
		if checked[path] {
			t.Errorf("%q is listed as unchecked and is also compared against a catalogue", path)
		}
	}
}

type payloadEnum struct {
	known []string
	paths [][]string
}

// payloadEnums is the catalogues and where the schema spells each one out.
func payloadEnums() map[string]payloadEnum {
	return map[string]payloadEnum{
		"address kind": {
			known: asStrings(protocol.AllAddressKinds),
			paths: [][]string{{"definitions", "address", "properties", "kind"}},
		},
		"media kind": {
			known: asStrings(protocol.AllMediaKinds),
			paths: [][]string{{"definitions", "content_media", "properties", "kind"}},
		},
		"association kind": {
			known: asStrings(protocol.AllAssociationKinds),
			paths: [][]string{{"definitions", "association", "properties", "kind"}},
		},
		"ad media type": {
			known: asStrings(protocol.AllAdMediaTypes),
			paths: [][]string{{"definitions", "referral", "properties", "media_type"}},
		},
		"media ref kind": {
			known: asStrings(protocol.AllMediaRefKinds),
			paths: [][]string{{"definitions", "media_ref", "properties", "kind"}},
		},
		"revoked by": {
			known: asStrings(protocol.AllRevokedBy),
			paths: [][]string{{"definitions", "event_message_revoked", "properties", "by"}},
		},
		"receipt kind": {
			known: asStrings(protocol.AllReceiptKinds),
			paths: [][]string{{"definitions", "event_message_receipt", "properties", "type"}},
		},
		"typing state": {
			known: asStrings(protocol.AllTypingStates),
			paths: [][]string{
				{"definitions", "event_chat_presence", "properties", "state"},
				{"definitions", "command_chat_presence", "properties", "state"},
			},
		},
		"presence state": {
			known: asStrings(protocol.AllPresenceStates),
			paths: [][]string{
				{"definitions", "event_presence_update", "properties", "state"},
				{"definitions", "command_presence_set", "properties", "state"},
			},
		},
		"history sync": {
			known: asStrings(protocol.AllHistorySyncs),
			paths: [][]string{{"definitions", "history_messages", "properties", "sync"}},
		},
		"unsupported reason": {
			known: asStrings(protocol.AllUnsupportedReasons),
			paths: [][]string{{"definitions", "content_unsupported", "properties", "reason"}},
		},
	}
}

// asStrings is the catalogue as the schema spells it. The catalogues are typed, and the
// enums they are compared against are plain strings.
func asStrings[T ~string](catalogue []T) []string {
	out := make([]string, 0, len(catalogue))
	for _, value := range catalogue {
		out = append(out, string(value))
	}
	return out
}

// schemaEnumPaths is every place the schema spells an enum out, as slash-joined paths.
func schemaEnumPaths(t *testing.T) []string {
	t.Helper()

	var document map[string]any
	read(t, filepath.Join(contractDir, "schema", "protocol.schema.json"), &document)

	var found []string
	var walk func(node any, path []string)
	// Down arrays as well as objects. A frame is a union, so `oneOf`, `anyOf` and
	// `allOf` decode as slices, and a walk that only descends into maps stops at the
	// edge of every one of them -- reporting that every enum is accounted for while not
	// having looked at the places JSON Schema puts alternatives.
	walk = func(node any, path []string) {
		switch node := node.(type) {
		case map[string]any:
			if _, has := node["enum"]; has {
				found = append(found, strings.Join(path, "/"))
			}
			for key, value := range node {
				walk(value, append(append([]string{}, path...), key))
			}
		case []any:
			for i, value := range node {
				walk(value, append(append([]string{}, path...), strconv.Itoa(i)))
			}
		}
	}
	walk(document, nil)
	if len(found) == 0 {
		t.Fatal("the schema has no enums at all, so this check is comparing nothing")
	}
	return found
}

// schemaEnum reads one enum out of the schema by the path it lives at, and fails when
// the path names nothing: a check that silently finds no enum is a check that passes on
// an empty comparison.
func schemaEnum(t *testing.T, path []string) []string {
	t.Helper()

	var document map[string]any
	read(t, filepath.Join(contractDir, "schema", "protocol.schema.json"), &document)

	// Through arrays as well as objects, because the walk that produces these paths goes
	// through both: a numeric step is an index into a `oneOf` or an `allOf`. Reading a
	// path this file can generate must not be the thing that fails.
	var node any = document
	for _, step := range path {
		switch container := node.(type) {
		case map[string]any:
			value, ok := container[step]
			if !ok {
				t.Fatalf("the schema has nothing at %v (missing %q)", path, step)
			}
			node = value
		case []any:
			index, err := strconv.Atoi(step)
			if err != nil || index < 0 || index >= len(container) {
				t.Fatalf("the schema has nothing at %v (%q is not an index into %d alternatives)",
					path, step, len(container))
			}
			node = container[index]
		default:
			t.Fatalf("%v is neither an object nor a list at %q", path, step)
		}
	}
	object, ok := node.(map[string]any)
	if !ok {
		t.Fatalf("the schema has no object at %v", path)
	}
	raw, ok := object["enum"].([]any)
	if !ok {
		t.Fatalf("the schema has no enum at %v", path)
	}
	published := make([]string, 0, len(raw))
	for _, value := range raw {
		published = append(published, value.(string))
	}
	return published
}

func TestNewErrorDegradesUnknownCode(t *testing.T) {
	err := protocol.NewError("not_a_contract_code", "boom")
	if err.Code != protocol.ErrorInternal {
		t.Fatalf("expected an unknown code to degrade to internal, got %q", err.Code)
	}
}

// A frame survives the round trip through the flat string map a stream entry is.
func TestFramesRoundTripThroughStreamFields(t *testing.T) {
	for name, fixture := range fixtures(t, "event") {
		t.Run("event/"+name, func(t *testing.T) {
			original := decodeEvent(t, fixture)
			fields, err := original.Fields()
			if err != nil {
				t.Fatalf("Fields: %v", err)
			}
			parsed, err := protocol.ParseEvent(fields)
			if err != nil {
				t.Fatalf("ParseEvent: %v", err)
			}
			assertSameFrame(t, original, parsed)
		})
	}
	for name, fixture := range fixtures(t, "command") {
		t.Run("command/"+name, func(t *testing.T) {
			original := decodeCommand(t, fixture)
			fields, err := original.Fields()
			if err != nil {
				t.Fatalf("Fields: %v", err)
			}
			parsed, err := protocol.ParseCommand(fields)
			if err != nil {
				t.Fatalf("ParseCommand: %v", err)
			}
			assertSameFrame(t, original, parsed)
		})
	}
}

func TestParseEventRejectsAnotherMajor(t *testing.T) {
	fields := map[string]string{
		"v": strconv.Itoa(protocol.Version + 1), "id": "1", "type": "session.state",
		"sid": "s", "epoch": "1", "seq": "1", "ts": "1755440000123", "payload": "{}",
	}
	if _, err := protocol.ParseEvent(fields); err == nil {
		t.Fatal("expected a newer major to be rejected")
	}
}

func TestCursorOrdersByEpochThenSeq(t *testing.T) {
	cases := []struct {
		newer, older protocol.Cursor
		want         bool
	}{
		{protocol.Cursor{Epoch: 1, Seq: 2}, protocol.Cursor{Epoch: 1, Seq: 1}, true},
		{protocol.Cursor{Epoch: 2, Seq: 0}, protocol.Cursor{Epoch: 1, Seq: 999}, true},
		{protocol.Cursor{Epoch: 1, Seq: 1}, protocol.Cursor{Epoch: 1, Seq: 1}, false},
		{protocol.Cursor{Epoch: 1, Seq: 999}, protocol.Cursor{Epoch: 2, Seq: 0}, false},
	}
	for _, c := range cases {
		if got := c.newer.After(c.older); got != c.want {
			t.Errorf("%s after %s = %v, want %v", c.newer, c.older, got, c.want)
		}
		parsed, err := protocol.ParseCursor(c.newer.String())
		if err != nil || parsed != c.newer {
			t.Errorf("round trip of %s gave %v (%v)", c.newer, parsed, err)
		}
	}
}

func compile(t *testing.T, pointer string) *jsonschema.Schema {
	t.Helper()
	file, err := os.Open(filepath.Join(contractDir, "schema", "protocol.schema.json"))
	if err != nil {
		t.Fatalf("open schema: %v", err)
	}
	defer file.Close()

	document, err := jsonschema.UnmarshalJSON(file)
	if err != nil {
		t.Fatalf("parse schema: %v", err)
	}
	compiler := jsonschema.NewCompiler()
	if err := compiler.AddResource("protocol.schema.json", document); err != nil {
		t.Fatalf("add schema: %v", err)
	}
	schema, err := compiler.Compile("protocol.schema.json" + pointer)
	if err != nil {
		t.Fatalf("compile %s: %v", pointer, err)
	}
	return schema
}

// fixtures returns every golden frame of a kind, keyed by file name.
func fixtures(t *testing.T, kind string) map[string]any {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(contractDir, "fixtures", kind+"s", "*.json"))
	if err != nil {
		t.Fatalf("glob fixtures: %v", err)
	}
	if len(paths) == 0 {
		t.Fatalf("no %s fixtures found", kind)
	}
	all := make(map[string]any, len(paths))
	for _, path := range paths {
		file, err := os.Open(path)
		if err != nil {
			t.Fatalf("open %s: %v", path, err)
		}
		fixture, err := jsonschema.UnmarshalJSON(file)
		file.Close()
		if err != nil {
			t.Fatalf("parse %s: %v", path, err)
		}
		all[strings.TrimSuffix(filepath.Base(path), ".json")] = fixture
	}
	return all
}

// schemaFrameTypes is every `type` const the union at #/definitions/<kind> names.
func schemaFrameTypes(t *testing.T, kind string) map[string]bool {
	t.Helper()

	var document map[string]any
	read(t, filepath.Join(contractDir, "schema", "protocol.schema.json"), &document)
	definitions, _ := document["definitions"].(map[string]any)

	found := map[string]bool{}
	var walk func(node any)
	// Down arrays as well as objects, for the reason schemaEnumPaths gives: the branches
	// sit inside `allOf` and `oneOf`, which decode as slices.
	walk = func(node any) {
		switch node := node.(type) {
		case map[string]any:
			if properties, ok := node["properties"].(map[string]any); ok {
				if discriminator, ok := properties["type"].(map[string]any); ok {
					if name, ok := discriminator["const"].(string); ok {
						found[name] = true
					}
				}
			}
			for _, value := range node {
				walk(value)
			}
		case []any:
			for _, value := range node {
				walk(value)
			}
		}
	}
	walk(definitions[kind])
	if len(found) == 0 {
		t.Fatalf("#/definitions/%s names no frame types, so this check is comparing nothing", kind)
	}
	return found
}

func typesInFixtures(t *testing.T, kind string) map[string]bool {
	t.Helper()
	seen := map[string]bool{}
	for _, fixture := range fixtures(t, kind) {
		frame, ok := fixture.(map[string]any)
		if !ok {
			t.Fatalf("%s fixture is not an object", kind)
		}
		name, _ := frame["type"].(string)
		seen[name] = true
	}
	return seen
}

func decodeEvent(t *testing.T, fixture any) protocol.Event {
	t.Helper()
	var event protocol.Event
	remarshal(t, fixture, &event)
	return event
}

func decodeCommand(t *testing.T, fixture any) protocol.Command {
	t.Helper()
	var command protocol.Command
	remarshal(t, fixture, &command)
	return command
}

// assertSameFrame compares two frames, treating the payload as JSON rather than as
// bytes: the round trip is not expected to preserve key order or whitespace.
func assertSameFrame[T protocol.Event | protocol.Command](t *testing.T, original, parsed T) {
	t.Helper()
	var want, got any
	remarshal(t, original, &want)
	remarshal(t, parsed, &got)
	if !reflect.DeepEqual(want, got) {
		t.Fatalf("frame changed across the round trip:\n want %v\n got  %v", want, got)
	}
}

func remarshal(t *testing.T, from, into any) {
	t.Helper()
	raw, err := json.Marshal(from)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if err := json.Unmarshal(raw, into); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
}

func read(t *testing.T, path string, into any) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	if err := json.Unmarshal(raw, into); err != nil {
		t.Fatalf("parse %s: %v", path, err)
	}
}

// A field cannot become required inside a protocol version. A connector pinned to an
// earlier v1 contract goes on sending the frame it was built to send, and a client
// vendoring this one has to keep accepting it: the version is what says whether the two
// can talk, and it has not moved.
//
// The frames listed here are the ones a version of this contract has published without a
// field a later one added. Adding to the list is how a new optional field is recorded;
// making one required is what bumps the version instead.
func TestAFieldAddedInsideAVersionStaysOptional(t *testing.T) {
	t.Parallel()

	for name, test := range map[string]struct {
		definition string
		payload    string
	}{
		"a passkey confirmation from before it was addressable": {
			definition: "event_pairing_passkey_confirmation",
			payload:    `{"code":"4821"}`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			schema := compile(t, "#/definitions/"+test.definition)
			var decoded any
			if err := json.Unmarshal([]byte(test.payload), &decoded); err != nil {
				t.Fatalf("unmarshal: %v", err)
			}
			if err := schema.Validate(decoded); err != nil {
				t.Fatalf("a frame an earlier %s published no longer validates: %v", protocolVersionLabel(), err)
			}
		})
	}
}

// protocolVersionLabel is the version this contract advertises, for the message above.
func protocolVersionLabel() string { return "v" + strconv.Itoa(protocol.Version) }

// The fixtures pin what a call frame carries; this pins what it cannot do without. Each
// field below is what the other side acts on -- the SDP the browser or the connector
// applies, the call_id a command is matched to -- so a frame missing it validates only if
// the schema stopped saying so, and then a client would send one. Every case is a pair:
// the frame that has to validate, and the same frame with one thing taken away or
// changed, so a refusal for some other reason does not count as this one.
func TestACallFrameMissingWhatItCarriesDoesNotValidate(t *testing.T) {
	t.Parallel()

	const (
		accept    = `{"call_id":"CALL1","sdp":"v=0"}`
		start     = `{"to":{"kind":"phone","id":"5511999990000"},"sdp":"v=0"}`
		terminate = `{"call_id":"CALL1"}`
		answered  = `{"call_id":"CALL1","sdp":"v=0"}`
		connect   = `{"pairing":"qr","calls":{"answer":true}}`
		offer     = `{"call_id":"CALL1","from":{"phone":"5541999990000"},"sdp":"v=0"}`
	)

	for name, test := range map[string]struct {
		definition, valid, invalid string
	}{
		"call.accept without the answer":      {"command_call_accept", accept, `{"call_id":"CALL1"}`},
		"call.accept without the call":        {"command_call_accept", accept, `{"sdp":"v=0"}`},
		"call.start without a callee":         {"command_call_start", start, `{"sdp":"v=0"}`},
		"call.start without the offer":        {"command_call_start", start, `{"to":{"kind":"phone","id":"5511999990000"}}`},
		"call.start to a raw jid":             {"command_call_start", start, `{"to":"5511999990000@s.whatsapp.net","sdp":"v=0"}`},
		"call.terminate without the call":     {"command_call_terminate", terminate, `{}`},
		"call.answered without the answer":    {"event_call_answered", answered, `{"call_id":"CALL1"}`},
		"call.answered without the call":      {"event_call_answered", answered, `{"sdp":"v=0"}`},
		"call.offer with an sdp not a string": {"event_call_offer", offer, `{"call_id":"CALL1","from":{"phone":"5541999990000"},"sdp":0}`},
		"calls.answer not a boolean":          {"command_session_connect", connect, `{"pairing":"qr","calls":{"answer":"yes"}}`},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			schema := compile(t, "#/definitions/"+test.definition)
			if test.valid == test.invalid {
				t.Fatalf("the invalid frame is the valid one: %s", test.invalid)
			}
			if err := schema.Validate(decode(t, test.valid)); err != nil {
				t.Fatalf("the frame this case starts from does not validate against %s: %v", test.definition, err)
			}
			if err := schema.Validate(decode(t, test.invalid)); err == nil {
				t.Fatalf("%s validates against %s, and a client could send it", test.invalid, test.definition)
			}
		})
	}
}

func decode(t *testing.T, payload string) any {
	t.Helper()
	var decoded any
	if err := json.Unmarshal([]byte(payload), &decoded); err != nil {
		t.Fatalf("unmarshal %s: %v", payload, err)
	}
	return decoded
}

// The detail is a name a client stores and reads back, so it is a non-empty string or it
// is not there. A null would have a client store "no subtype" next to a placeholder that
// had one, and a number would be the enum's value on the wire, which is the one thing a
// newer WhatsApp is free to change.
func TestAPlaceholdersDetailIsANameOrAbsent(t *testing.T) {
	schema := compile(t, "#/definitions/content_unsupported")
	for _, tc := range []struct {
		name    string
		content map[string]any
		valid   bool
	}{
		{"absent", map[string]any{"type": "unsupported", "reason": "undecryptable"}, true},
		{"a name", map[string]any{"type": "unsupported", "reason": "protocol", "detail": "SHARE_PHONE_NUMBER"}, true},
		{"a number", map[string]any{"type": "unsupported", "reason": "protocol", "detail": 11}, false},
		{"null", map[string]any{"type": "unsupported", "reason": "protocol", "detail": nil}, false},
		{"empty", map[string]any{"type": "unsupported", "reason": "unknown_type", "detail": ""}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := schema.Validate(tc.content)
			if tc.valid && err != nil {
				t.Fatalf("rejected: %v", err)
			}
			if !tc.valid && err == nil {
				t.Fatal("accepted")
			}
		})
	}
}

// The connector refuses a video note that is not a video, or that carries a caption, and
// a client that validates a command against the schema should be told the same before it
// sends. Each case starts from the video note that validates and changes one thing.
func TestAVideoNoteTheConnectorRefusesDoesNotValidate(t *testing.T) {
	t.Parallel()

	const note = `{"type":"media","kind":"video","video_note":true,"caption":null}`
	schema := compile(t, "#/definitions/content_media")
	if err := schema.Validate(decode(t, note)); err != nil {
		t.Fatalf("the video note this test starts from does not validate: %v", err)
	}
	for name, invalid := range map[string]string{
		"on an image":    `{"type":"media","kind":"image","video_note":true}`,
		"with a caption": `{"type":"media","kind":"video","video_note":true,"caption":"olha"}`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			if err := schema.Validate(decode(t, invalid)); err == nil {
				t.Fatalf("%s validates, and the connector refuses it", invalid)
			}
		})
	}
	// The flag left false is an ordinary file, and an image with a caption stays valid.
	if err := schema.Validate(decode(t, `{"type":"media","kind":"image","video_note":false,"caption":"olha"}`)); err != nil {
		t.Fatalf("an image with the flag false was refused: %v", err)
	}
}

// What the schema says about a view-once send, for what TestTheSchemaRefusesTheMediaFieldsTheConnectorRefuses
// cannot reach: that one compares content alone, and where the message goes is not in it.
func TestAViewOnceSendToAStatusDoesNotValidate(t *testing.T) {
	t.Parallel()

	schema := compile(t, "#/definitions/command_message_send")
	send := func(to, content string) string {
		return `{"message_id":"3EB0","to":{"kind":"` + to + `","id":"5541999990000"},"content":` + content + `}`
	}
	const once = `{"type":"media","kind":"image","view_once":true}`
	for name, tc := range map[string]struct {
		frame string
		valid bool
	}{
		"to a person":                {send("phone", once), true},
		"to a group":                 {send("group", once), true},
		"to a status":                {send("status", once), false},
		"an ordinary file to status": {send("status", `{"type":"media","kind":"image","view_once":false}`), true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			if err := schema.Validate(decode(t, tc.frame)); (err == nil) != tc.valid {
				t.Fatalf("%s: valid is %v, want %v (%v)", tc.frame, err == nil, tc.valid, err)
			}
		})
	}
}
