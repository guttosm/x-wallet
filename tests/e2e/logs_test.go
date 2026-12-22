//go:build e2e

package e2e_test

import (
	"encoding/json"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/guttosm/x-wallet/tests/stack"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// logged are the services whose logs are read: all of them.
var logged = []stack.Service{
	stack.TransferService, stack.FraudService, stack.LedgerService, stack.OnboardingService,
	stack.KYCService, stack.IdentityService, stack.WalletService, stack.NotificationService,
}

// TestLogsHoldNoCustomerData: the logs of the services never have what a customer sent (the rules
// are in docs/logging.md). It signs a customer up and makes transfers that complete, are refused
// and are not valid, each with values that appear nowhere else, and looks for them in every log.
func TestLogsHoldNoCustomerData(t *testing.T) {
	t.Parallel()

	const (
		name = "Zuleica Marcador"

		// Amounts in cents. Nobody can pay the second
		paid    int64 = 7_919
		tooMuch int64 = 817_263_549

		badCurrency = "MARCADOR-MOEDA"
	)

	ctx := scenario(t)
	since := time.Now()

	onboarding, email := onboard(t, name, approvedCPF)
	require.Equal(t, stack.OnboardingCompleted, onboarding.Status, "history: %v", actions(onboarding))
	waitForAccount(ctx, t, onboarding.AccountID)

	in := transfer(ctx, t, counterparty, onboarding.AccountID, paid)
	require.Equal(t, stack.StatusCompleted, in.Status)
	out := transfer(ctx, t, onboarding.AccountID, counterparty, paid)
	require.Equal(t, stack.StatusCompleted, out.Status)

	refused := transfer(ctx, t, onboarding.AccountID, counterparty, tooMuch)
	require.Equal(t, stack.StatusRejected, refused.Status)

	reversed := transfer(ctx, t, counterparty, blockedAccount, 100)
	require.Equal(t, stack.StatusReversed, reversed.Status)

	unknown := "acc-" + uuid.NewString()
	_, err := wallet.Transfers.Start(ctx, newKey(),
		stack.TransferRequest{From: unknown, To: counterparty, Amount: tooMuch, Currency: badCurrency})

	var refusal *stack.StatusError
	require.ErrorAs(t, err, &refusal, "A currency that does not exist must be refused")
	assert.Less(t, refusal.Status, http.StatusInternalServerError)
	assert.NotContains(t, refusal.Body, badCurrency, "The answer names the field and the rule, not the value")

	// The e-mails are the last thing the services do
	_, err = wallet.EmailsTo(ctx, email, 3)
	require.NoError(t, err)

	exactly := func(value string) *regexp.Regexp { return regexp.MustCompile(`(?i)` + regexp.QuoteMeta(value)) }

	forbidden := map[string]*regexp.Regexp{
		"the e-mail":           exactly(email),
		"the CPF":              exactly(approvedCPF),
		"the account":          exactly(onboarding.AccountID),
		"an account id":        regexp.MustCompile(`\bacc-`),
		"the refused amount":   exactly("817263549"),
		"the refused currency": exactly(badCurrency),
		"a token":              regexp.MustCompile(`\beyJ`),
	}

	// A part of the name says who the customer is as well as all of it
	for word := range strings.FieldsSeq(name) {
		forbidden["the name "+word] = exactly(word)
	}

	var all strings.Builder

	for _, service := range logged {
		logs, err := wallet.Logs(ctx, service, since)
		require.NoError(t, err)
		require.NotEmpty(t, logs, "%s logged nothing, so nothing was checked", service)

		all.WriteString(logs)

		for line := range strings.Lines(logs) {
			for what, value := range forbidden {
				if value.MatchString(line) {
					t.Errorf("%s logged %s: %s", service, what, line)
				}
			}

			if holdsNumber(line, paid) {
				t.Errorf("%s logged the amount: %s", service, line)
			}
		}
	}

	for _, id := range []string{onboarding.ID, in.ID, refused.ID, reversed.ID} {
		assert.Contains(t, all.String(), id, "What happened to %s cannot be found in the logs", id)
	}
}

// notAmounts are the fields with a number that is no amount of a customer, which may be equal to one
// by chance. The totals of the reconciliation are in the logs on purpose.
var notAmounts = []string{
	"time", "duration", "retry_in", "messaging.partition", "messaging.offset", "http.request.body_bytes",
	"dd.trace_id", "dd.span_id", "expected", "actual", "difference",
}

// holdsNumber reports whether a line has the number as a value, or as a word of a text. A number that
// is only a part of an id or of a longer number does not count.
func holdsNumber(line string, number int64) bool {
	digits := strconv.FormatInt(number, 10)
	word := regexp.MustCompile(`(?:^|[\s"'=:(\[{,])` + digits + `(?:$|[\s"',;)\]}]|\.(?:\D|$))`)

	decoder := json.NewDecoder(strings.NewReader(line))
	decoder.UseNumber()

	// A line that is not JSON, such as one of a panic, is a text
	var fields map[string]any
	if decoder.Decode(&fields) != nil {
		return word.MatchString(line)
	}

	var holds func(value any) bool

	holds = func(value any) bool {
		switch value := value.(type) {
		case json.Number:
			return value.String() == digits
		case string:
			return word.MatchString(value)
		case []any:
			return slices.ContainsFunc(value, holds)
		case map[string]any:
			for name, field := range value {
				if !slices.Contains(notAmounts, name) && holds(field) {
					return true
				}
			}
		}

		return false
	}

	return holds(fields)
}
