package mail_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sesv2"
	"github.com/guttosm/x-wallet/services/notification-service/internal/mail"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeSES records the requests it gets and answers with err.
type fakeSES struct {
	requests []*sesv2.SendEmailInput
	err      error
}

func (f *fakeSES) SendEmail(_ context.Context, params *sesv2.SendEmailInput, _ ...func(*sesv2.Options)) (*sesv2.SendEmailOutput, error) {
	f.requests = append(f.requests, params)

	return &sesv2.SendEmailOutput{}, f.err
}

func TestSES_Send(t *testing.T) {
	t.Parallel()

	fake := &fakeSES{}
	mailer := mail.NewSES(fake, "X Wallet <sender@example.com>")

	err := mailer.Send(context.Background(), mail.Message{To: "alice@example.com", Subject: "Olá", HTML: "<p>hi</p>", ID: "n-1"})

	require.NoError(t, err)
	require.Len(t, fake.requests, 1)

	request := fake.requests[0]
	assert.Equal(t, "sender@example.com", aws.ToString(request.FromEmailAddress), "The envelope is the bare, verified address")
	assert.Equal(t, []string{"alice@example.com"}, request.Destination.ToAddresses)

	raw := string(request.Content.Raw.Data)
	assert.Contains(t, raw, "From: X Wallet <sender@example.com>\r\n")
	assert.Contains(t, raw, "To: alice@example.com\r\n")
	assert.Contains(t, raw, "Message-ID: <n-1@x-wallet>\r\n")
	assert.True(t, strings.Contains(raw, "Subject: =?utf-8?q?"), "The subject is encoded")
}

func TestSES_SendFails(t *testing.T) {
	t.Parallel()

	refused := errors.New("MessageRejected")
	mailer := mail.NewSES(&fakeSES{err: refused}, "sender@example.com")

	err := mailer.Send(context.Background(), mail.Message{To: "alice@example.com"})

	require.ErrorIs(t, err, refused)
}

func TestSES_RejectsHeaderInjection(t *testing.T) {
	t.Parallel()

	fake := &fakeSES{}

	err := mail.NewSES(fake, "sender@example.com").Send(context.Background(), mail.Message{To: "a@example.com\r\nBcc: b@example.com"})

	require.Error(t, err)
	assert.Empty(t, fake.requests, "Nothing is sent")
}
