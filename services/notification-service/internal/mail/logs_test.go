package mail_test

import (
	"bufio"
	"context"
	"errors"
	"net"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sesv2/types"
	"github.com/guttosm/x-wallet/services/notification-service/internal/logtest"
	"github.com/guttosm/x-wallet/services/notification-service/internal/mail"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var logs *logtest.Recorder

func TestMain(m *testing.M) {
	logs = logtest.Install()

	m.Run()
}

// sender is what both transports are.
type sender interface {
	Send(ctx context.Context, message mail.Message) error
}

// refusingServer answers RCPT TO with a refusal, and everything else with a yes.
func refusingServer(t *testing.T, refusal string) string {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })

	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()

		_, _ = conn.Write([]byte("220 fake ESMTP\r\n"))

		for scanner := bufio.NewScanner(conn); scanner.Scan(); {
			reply := "250 ok"
			if strings.HasPrefix(scanner.Text(), "RCPT") {
				reply = refusal
			}

			_, _ = conn.Write([]byte(reply + "\r\n"))
		}
	}()

	return listener.Addr().String()
}

// unavailable is an answer of the AWS SDK for a service that is down.
type unavailable struct{}

func (unavailable) Error() string       { return "InternalFailure for zulmira@marker.example" }
func (unavailable) ErrorCode() string   { return "InternalFailure" }
func (unavailable) HTTPStatusCode() int { return 503 }

// A server that refuses a message quotes the address or the user: the line tells its codes only.
func TestSend_LogsTheCallsThatFail(t *testing.T) {
	t.Parallel()

	const from = "X Wallet <no-reply@x-wallet.local>"

	tests := []struct {
		name      string
		mailer    func(t *testing.T) sender
		wantMsg   string
		wantName  string
		wantKind  string
		wantCause string
	}{
		{
			name: "smtp refuses the recipient",
			mailer: func(t *testing.T) sender {
				t.Helper()
				return mail.NewSMTP(refusingServer(t, "550 5.1.1 <zulmira@marker.example>: user zulmira.marker unknown"), from)
			},
			wantMsg: "smtp send_email refused", wantName: "smtp", wantKind: "refused", wantCause: "mail: recipient refused: answered 550 5.1.1",
		},
		{
			name: "smtp goes away",
			mailer: func(t *testing.T) sender {
				t.Helper()
				return mail.NewSMTP(refusingServer(t, "421 closing on zulmira.marker"), from)
			},
			wantMsg: "smtp send_email unavailable", wantName: "smtp", wantKind: "unavailable", wantCause: "mail: recipient refused: answered 421",
		},
		{
			name: "smtp answers something else",
			mailer: func(t *testing.T) sender {
				t.Helper()
				return mail.NewSMTP(refusingServer(t, "no: zulmira.marker is unknown"), from)
			},
			wantMsg: "smtp send_email internal", wantName: "smtp", wantKind: "internal",
			wantCause: "mail: recipient refused: answered with a line that is not SMTP: invalid response code",
		},
		{
			name: "smtp answers next to nothing",
			mailer: func(t *testing.T) sender {
				t.Helper()
				return mail.NewSMTP(refusingServer(t, "Zul"), from)
			},
			wantMsg: "smtp send_email internal", wantName: "smtp", wantKind: "internal",
			wantCause: "mail: recipient refused: answered with a line that is not SMTP: short response",
		},
		{
			name: "ses refuses the message",
			mailer: func(*testing.T) sender {
				return mail.NewSES(&fakeSES{err: &types.MessageRejected{Message: aws.String("not verified: Zulmira Marker")}}, from)
			},
			wantMsg: "ses send_email refused", wantName: "ses", wantKind: "refused", wantCause: "mail: SES refused the message: answered MessageRejected",
		},
		{
			name: "ses is down",
			mailer: func(*testing.T) sender {
				return mail.NewSES(&fakeSES{err: unavailable{}}, from)
			},
			wantMsg: "ses send_email unavailable", wantName: "ses", wantKind: "unavailable", wantCause: "mail: SES refused the message: answered InternalFailure",
		},
		{
			name: "ses does not answer",
			mailer: func(*testing.T) sender {
				return mail.NewSES(&fakeSES{err: context.DeadlineExceeded}, from)
			},
			wantMsg: "ses send_email timeout", wantName: "ses", wantKind: "timeout", wantCause: "mail: SES refused the message: context deadline exceeded",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := tt.mailer(t).Send(context.Background(), mail.Message{
				To: "zulmira@marker.example", Subject: "Bem-vinda, Zulmira Marker", HTML: "<p>wal-marker</p>", ID: t.Name(),
			})
			require.Error(t, err)

			lines := logs.With("notification_id", t.Name())
			require.Len(t, lines, 1)
			assert.Equal(t, tt.wantMsg, lines[0]["msg"])
			assert.Equal(t, tt.wantName, lines[0]["dependency.name"])
			assert.Equal(t, "send_email", lines[0]["dependency.operation"])
			assert.Equal(t, tt.wantKind, lines[0]["error.kind"])
			assert.Equal(t, tt.wantCause, lines[0]["error.cause"])

			for _, marker := range []string{"ulmira", "arker", "Zul"} {
				assert.NotContains(t, strings.ReplaceAll(logs.Text(), t.Name(), ""), marker)
			}
		})
	}
}

// The server was never asked, so nothing failed: the notifier says what became of the e-mail.
func TestSend_AnInvalidRecipientIsNotAFailureOfTheServer(t *testing.T) {
	t.Parallel()

	message := mail.Message{To: "zulmira@marker.example\r\nBcc: x@marker.example", ID: t.Name()}

	require.True(t, errors.Is(mail.NewSMTP("127.0.0.1:1", "a@b.c").Send(context.Background(), message), mail.ErrInvalidRecipient))
	require.True(t, errors.Is(mail.NewSES(&fakeSES{}, "a@b.c").Send(context.Background(), message), mail.ErrInvalidRecipient))
	assert.Empty(t, logs.With("notification_id", t.Name()))
}
