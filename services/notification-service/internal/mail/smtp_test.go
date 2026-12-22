package mail_test

import (
	"bufio"
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/guttosm/x-wallet/services/notification-service/internal/mail"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeServer speaks just enough SMTP to take one message, and records the commands it got.
func fakeServer(t *testing.T) (addr string, commands chan []string) {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })

	commands = make(chan []string, 1)

	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()

		reader, got := bufio.NewReader(conn), []string{}
		reply := func(line string) { _, _ = conn.Write([]byte(line + "\r\n")) }

		reply("220 fake ESMTP")

		for {
			line, err := reader.ReadString('\n')
			if err != nil {
				commands <- got
				return
			}

			line = strings.TrimRight(line, "\r\n")
			got = append(got, line)

			switch upper := strings.ToUpper(line); {
			case strings.HasPrefix(upper, "EHLO"), strings.HasPrefix(upper, "HELO"):
				reply("250 fake")
			case strings.HasPrefix(upper, "MAIL FROM:<"), strings.HasPrefix(upper, "RCPT TO:<"):
				reply("250 ok")
			case strings.HasPrefix(upper, "MAIL FROM:"):
				// Like Mailpit: a display name in the envelope is a syntax error
				reply("501 5.5.4 invalid FROM parameter")
			case upper == "DATA":
				reply("354 go ahead")

				for {
					data, err := reader.ReadString('\n')
					if err != nil || data == ".\r\n" {
						break
					}
				}

				reply("250 queued")
			case upper == "QUIT":
				reply("221 bye")
				commands <- got

				return
			default:
				reply("250 ok")
			}
		}
	}()

	return listener.Addr().String(), commands
}

// The sender carries a display name in the From header, and only its address in MAIL FROM.
func TestSMTP_SendsWithTheBareAddressInTheEnvelope(t *testing.T) {
	t.Parallel()

	addr, commands := fakeServer(t)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := mail.NewSMTP(addr, "X Wallet <no-reply@x-wallet.local>").
		Send(ctx, mail.Message{To: "maria@example.com", Subject: "Olá", HTML: "<p>oi</p>", ID: "e-1"})
	require.NoError(t, err)

	got := <-commands
	assert.Contains(t, got, "MAIL FROM:<no-reply@x-wallet.local>")
	assert.Contains(t, got, "RCPT TO:<maria@example.com>")
}

func TestSMTP_RefusesLineBreaksInTheRecipient(t *testing.T) {
	t.Parallel()

	err := mail.NewSMTP("127.0.0.1:1", "a@b.c").Send(context.Background(), mail.Message{To: "x@y.z\r\nBcc: evil@y.z"})

	require.ErrorContains(t, err, "line break")
}
