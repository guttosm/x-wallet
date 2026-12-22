// Package contracttest checks that events respect their schema. Producers use it on the documents
// they publish, and consumers use its fixtures as the documents they must be able to handle, so
// both sides are tested against the same contract that `buf breaking` protects in the schemas.
package contracttest

import (
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"reflect"
	"regexp"
	"sort"
	"strconv"
	"testing"

	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	// The generated packages register their messages, which is how a document finds its schema.
	// Every package under pkg/contracts/gen must be listed here.
	_ "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/fraud/v1"
	_ "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/identity/v1"
	_ "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/kyc/v1"
	_ "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/ledger/v1"
	_ "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/onboarding/v1"
	_ "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/transfer/v1"
	_ "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/wallet/v1"
)

// fixtures holds one example document for every event.
//
//go:embed fixtures/*.json
var fixtures embed.FS

// ErrNonConforming is returned when a document does not respect the schema of its event.
var ErrNonConforming = errors.New("event does not conform to its schema")

// A message is wallet.<context>.v<version>.<Type>, e.g. wallet.transfer.v1.TransferRequested.
var messageName = regexp.MustCompile(`^wallet\.[a-z]+\.v(\d+)\.(\w+)$`)

// Check verifies a document against the schema of the event it carries.
//
//   - The envelope must be valid: every required field, with the right shape.
//   - A schema must be registered for the type and version of the event.
//   - The payload must match that schema exactly. Consumers ignore fields they do not know, but a
//     producer must not send them: a field the schema lacks is a producer out of date, or a typo.
//   - The payload must be in the canonical form producers emit (proto field names, 64-bit integers
//     as strings, no zero values), so what is tested is what goes on the wire.
//
// The error is ErrNonConforming saying what is wrong, or the error of the envelope.
func Check(document []byte) (*events.Envelope, error) {
	envelope, err := events.Parse(document)
	if err != nil {
		return nil, err
	}

	message, err := newMessage(envelope.Type, envelope.Version)
	if err != nil {
		return nil, err
	}

	strict := protojson.UnmarshalOptions{DiscardUnknown: false}
	if err := strict.Unmarshal(envelope.Payload, message); err != nil {
		return nil, fmt.Errorf("%w: %s v%d payload: %w", ErrNonConforming, envelope.Type, envelope.Version, err)
	}

	canonical, err := protojson.MarshalOptions{UseProtoNames: true}.Marshal(message)
	if err != nil {
		return nil, err
	}

	if !sameJSON(canonical, envelope.Payload) {
		return nil, fmt.Errorf("%w: %s v%d payload is not in canonical form\n  got:  %s\n  want: %s",
			ErrNonConforming, envelope.Type, envelope.Version, envelope.Payload, canonical)
	}

	return envelope, nil
}

// Conforms fails the test unless the document respects the schema of its event. See Check.
func Conforms(t testing.TB, document []byte) *events.Envelope {
	t.Helper()

	envelope, err := Check(document)
	require.NoError(t, err)

	return envelope
}

// Fixture returns the example document of an event, the one every consumer must be able to handle.
func Fixture(t testing.TB, eventType string, version int) []byte {
	t.Helper()

	data, err := fixtures.ReadFile(path.Join("fixtures", fixtureName(eventType, version)))
	require.NoError(t, err, "No fixture for %s v%d: add fixtures/%s", eventType, version, fixtureName(eventType, version))

	return data
}

// FixtureNames lists the fixtures, as file names such as TransferRequested.v1.json.
func FixtureNames() []string {
	entries, err := fixtures.ReadDir("fixtures")
	if err != nil {
		return nil
	}

	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}

	sort.Strings(names)

	return names
}

// fixtureName is the file name of the fixture of an event.
func fixtureName(eventType string, version int) string {
	return fmt.Sprintf("%s.v%d.json", eventType, version)
}

// newMessage creates an empty message of the schema registered for the type and version of an event.
func newMessage(eventType string, version int) (proto.Message, error) {
	var found protoreflect.MessageType

	protoregistry.GlobalTypes.RangeMessages(func(messageType protoreflect.MessageType) bool {
		parts := messageName.FindStringSubmatch(string(messageType.Descriptor().FullName()))
		if parts == nil {
			return true
		}

		registered, err := strconv.Atoi(parts[1])
		if err == nil && registered == version && parts[2] == eventType {
			found = messageType
			return false
		}

		return true
	})

	if found == nil {
		return nil, fmt.Errorf("%w: no schema is registered for %s v%d", ErrNonConforming, eventType, version)
	}

	return found.New().Interface(), nil
}

// sameJSON reports whether two JSON documents have the same content, whatever their layout.
func sameJSON(a, b []byte) bool {
	var left, right any

	if json.Unmarshal(a, &left) != nil || json.Unmarshal(b, &right) != nil {
		return false
	}

	return reflect.DeepEqual(left, right)
}
