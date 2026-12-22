package contracttest_test

import (
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	transferv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/transfer/v1"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/events/contracttest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// protoDir holds the schemas, which the fixtures must cover.
const protoDir = "../../contracts/proto"

// withPayload returns the fixture with its payload replaced, to build documents that break the contract.
func withPayload(t *testing.T, payload string) []byte {
	t.Helper()

	var document map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(contracttest.Fixture(t, "TransferRequested", 1), &document))

	document["payload"] = json.RawMessage(payload)

	data, err := json.Marshal(document)
	require.NoError(t, err)

	return data
}

// withEnvelope returns the fixture with one field of the envelope replaced.
func withEnvelope(t *testing.T, field, value string) []byte {
	t.Helper()

	var document map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(contracttest.Fixture(t, "TransferRequested", 1), &document))

	document[field] = json.RawMessage(value)

	data, err := json.Marshal(document)
	require.NoError(t, err)

	return data
}

func TestFixtures_AllConform(t *testing.T) {
	t.Parallel()

	names := contracttest.FixtureNames()
	require.NotEmpty(t, names)

	for _, name := range names {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			eventType, version := parseFixtureName(t, name)

			envelope := contracttest.Conforms(t, contracttest.Fixture(t, eventType, version))

			assert.Equal(t, eventType, envelope.Type)
			assert.Equal(t, version, envelope.Version)
		})
	}
}

// Adding an event to a schema without an example for it, or leaving an example of an event that
// is gone, fails here. This is what keeps the examples in step with the schemas.
func TestFixtures_CoverEveryEventOfTheSchemas(t *testing.T) {
	t.Parallel()

	declared := map[string]bool{}

	pkgLine := regexp.MustCompile(`(?m)^package\s+wallet\.\w+\.v(\d+);`)
	messageLine := regexp.MustCompile(`(?m)^message\s+(\w+)\s*\{`)

	err := filepath.WalkDir(protoDir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() || !strings.HasSuffix(path, ".proto") {
			return err
		}

		source, err := os.ReadFile(path)
		require.NoError(t, err)

		version := pkgLine.FindStringSubmatch(string(source))
		require.NotNil(t, version, "%s has no package like wallet.<context>.v1", path)

		for _, message := range messageLine.FindAllStringSubmatch(string(source), -1) {
			v, err := strconv.Atoi(version[1])
			require.NoError(t, err)

			declared[message[1]+".v"+strconv.Itoa(v)+".json"] = true
		}

		return nil
	})
	require.NoError(t, err)
	require.NotEmpty(t, declared, "No event was found in %s", protoDir)

	have := map[string]bool{}
	for _, name := range contracttest.FixtureNames() {
		have[name] = true
	}

	for name := range declared {
		assert.True(t, have[name], "The schema declares %s but there is no fixture for it: add pkg/events/contracttest/fixtures/%s", name, name)
	}

	for name := range have {
		assert.True(t, declared[name], "Fixture %s has no schema: delete it, or restore the event", name)
	}
}

func TestFixture_CanBeHandledLikeAConsumerWould(t *testing.T) {
	t.Parallel()

	envelope, err := events.Parse(contracttest.Fixture(t, "TransferRequested", 1))
	require.NoError(t, err)

	// The way every consumer reads an event
	var requested transferv1.TransferRequested
	require.NoError(t, envelope.DecodePayload(&requested))

	assert.Equal(t, "0194f3a2-7c1d-7e55-8b21-4a6f9d0c3e17", requested.GetTransferId())
	assert.Equal(t, "acc-001", requested.GetSourceAccountId())
	assert.Equal(t, "acc-002", requested.GetDestinationAccountId())
	assert.EqualValues(t, 1500, requested.GetAmount())
	assert.Equal(t, "BRL", requested.GetCurrency())

	assert.Equal(t, "req-123", envelope.CorrelationID)
	assert.Equal(t, envelope.AggregateID, envelope.SagaID)
	assert.Empty(t, envelope.CausationID, "The first event of a saga is caused by a request")
}

func TestFixture_EventsWeProduceHaveTheSameShape(t *testing.T) {
	t.Parallel()

	// What a producer emits today must be what the fixture says
	produced, err := events.New(
		events.Metadata{AggregateID: "agg-1", CorrelationID: "req-123", SagaID: "agg-1"},
		&transferv1.TransferRequested{
			TransferId:           "agg-1",
			SourceAccountId:      "acc-001",
			DestinationAccountId: "acc-002",
			Amount:               1500,
			Currency:             "BRL",
		},
	)
	require.NoError(t, err)

	document, err := json.Marshal(produced)
	require.NoError(t, err)

	contracttest.Conforms(t, document)
}

func TestCheck_RejectsWhatBreaksTheContract(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		document []byte
		wantErr  string
	}{
		{
			name:     "field the schema does not have",
			document: withPayload(t, `{"transfer_id":"t","source_account_id":"a","destination_account_id":"b","amount":"1500","currency":"BRL","fee":"10"}`),
			wantErr:  "fee",
		},
		{
			name:     "field renamed in the producer",
			document: withPayload(t, `{"transfer_id":"t","source_account_id":"a","destination_account_id":"b","amount":"1500","currency_code":"BRL"}`),
			wantErr:  "currency_code",
		},
		{
			name:     "amount that is not a number",
			document: withPayload(t, `{"transfer_id":"t","source_account_id":"a","destination_account_id":"b","amount":"fifteen","currency":"BRL"}`),
			wantErr:  "amount",
		},
		{
			name:     "amount as a JSON number, not a string",
			document: withPayload(t, `{"transfer_id":"t","source_account_id":"a","destination_account_id":"b","amount":1500,"currency":"BRL"}`),
			wantErr:  "canonical form",
		},
		{
			name:     "camelCase names instead of the proto names",
			document: withPayload(t, `{"transferId":"t","sourceAccountId":"a","destinationAccountId":"b","amount":"1500","currency":"BRL"}`),
			wantErr:  "canonical form",
		},
		{
			name:     "zero value written out",
			document: withPayload(t, `{"transfer_id":"t","source_account_id":"a","destination_account_id":"b","amount":"0","currency":"BRL"}`),
			wantErr:  "canonical form",
		},
		{
			name:     "event with no schema",
			document: withEnvelope(t, "type", `"TransferTeleported"`),
			wantErr:  "no schema is registered for TransferTeleported v1",
		},
		{
			name:     "version with no schema",
			document: withEnvelope(t, "version", `2`),
			wantErr:  "no schema is registered for TransferRequested v2",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			envelope, err := contracttest.Check(tt.document)

			require.ErrorIs(t, err, contracttest.ErrNonConforming)
			assert.Contains(t, err.Error(), tt.wantErr)
			assert.Nil(t, envelope)
		})
	}
}

func TestCheck_RejectsABrokenEnvelope(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		document []byte
	}{
		{name: "not JSON", document: []byte("not json")},
		{name: "no event id", document: withEnvelope(t, "event_id", `""`)},
		{name: "event id is not a UUID", document: withEnvelope(t, "event_id", `"42"`)},
		{name: "no correlation id", document: withEnvelope(t, "correlation_id", `""`)},
		{name: "payload is not an object", document: withEnvelope(t, "payload", `"text"`)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := contracttest.Check(tt.document)

			assert.ErrorIs(t, err, events.ErrInvalidEnvelope)
		})
	}
}

func parseFixtureName(t *testing.T, name string) (string, int) {
	t.Helper()

	parts := regexp.MustCompile(`^(\w+)\.v(\d+)\.json$`).FindStringSubmatch(name)
	require.NotNil(t, parts, "Fixture %s must be named <Event>.v<version>.json", name)

	version, err := strconv.Atoi(parts[2])
	require.NoError(t, err)

	return parts[1], version
}
