// Package mail sends the e-mails of the notifications over SMTP. In the Compose stack the server
// is Mailpit, which keeps every message for the demo instead of delivering it.
package mail

import (
	"context"
	"encoding/base64"
	"errors"
	"mime"
	"net"
	netmail "net/mail"
	"net/smtp"
	"strings"
	"time"
)

// dialTimeout bounds the connection to the server.
const dialTimeout = 10 * time.Second

// ErrInvalidRecipient is returned for a recipient no server is asked about.
var ErrInvalidRecipient = errors.New("mail: a recipient cannot contain a line break")

// Message is one e-mail.
type Message struct {
	// The address.
	To string
	// The subject.
	Subject string
	// The body.
	HTML string
	// A unique id, sent as Message-ID, so a server or a reader can tell copies apart.
	ID string
}

// SMTP sends messages to one server, without authentication or TLS, as Mailpit takes them.
type SMTP struct {
	addr string

	// from is the sender as the From header shows it, e.g. "X Wallet <no-reply@example.com>";
	// envelope is its bare address, the only form MAIL FROM takes.
	from     string
	envelope string
}

// NewSMTP creates a new instance of SMTP.
func NewSMTP(addr, from string) *SMTP {
	envelope := from
	if parsed, err := netmail.ParseAddress(from); err == nil {
		envelope = parsed.Address
	}

	return &SMTP{addr: addr, from: from, envelope: envelope}
}

// Send sends a message.
func (s *SMTP) Send(ctx context.Context, message Message) error {
	if strings.ContainsAny(message.To, "\r\n") {
		return ErrInvalidRecipient
	}

	start := time.Now()

	err := s.deliver(ctx, message)
	if err != nil {
		logFailure(ctx, "smtp", start, message.ID, err)
	}

	return err
}

// deliver hands a message to the server.
func (s *SMTP) deliver(ctx context.Context, message Message) error {
	dialer := net.Dialer{Timeout: dialTimeout}

	conn, err := dialer.DialContext(ctx, "tcp", s.addr)
	if err != nil {
		return &sendError{"mail: failed to reach " + s.addr, err}
	}

	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	}

	host, _, _ := net.SplitHostPort(s.addr)

	client, err := smtp.NewClient(conn, host)
	if err != nil {
		_ = conn.Close()
		return &sendError{"mail: failed to greet " + s.addr, err}
	}
	defer func() { _ = client.Close() }()

	if err := client.Mail(s.envelope); err != nil {
		return &sendError{"mail: sender refused", err}
	}

	if err := client.Rcpt(message.To); err != nil {
		return &sendError{"mail: recipient refused", err}
	}

	writer, err := client.Data()
	if err != nil {
		return &sendError{"mail: failed to start the message", err}
	}

	if _, err := writer.Write(compose(s.from, message)); err != nil {
		return &sendError{"mail: failed to write the message", err}
	}

	if err := writer.Close(); err != nil {
		return &sendError{"mail: message refused", err}
	}

	if err := client.Quit(); err != nil {
		return &sendError{"mail: failed to end the session", err}
	}

	return nil
}

// compose writes a message as MIME: an HTML body in base64, the subject encoded for any language.
func compose(from string, message Message) []byte {
	body := base64.StdEncoding.EncodeToString([]byte(message.HTML))

	var lines []string
	for len(body) > 76 {
		lines, body = append(lines, body[:76]), body[76:]
	}

	lines = append(lines, body)

	headers := []string{
		"From: " + from,
		"To: " + message.To,
		"Subject: " + mime.QEncoding.Encode("utf-8", message.Subject),
		"Message-ID: <" + message.ID + "@x-wallet>",
		"Date: " + time.Now().UTC().Format(time.RFC1123Z),
		"MIME-Version: 1.0",
		"Content-Type: text/html; charset=utf-8",
		"Content-Transfer-Encoding: base64",
	}

	return []byte(strings.Join(headers, "\r\n") + "\r\n\r\n" + strings.Join(lines, "\r\n") + "\r\n")
}
