// Package templates renders the e-mails of the notifications: one html/template per kind
// of message, inside a shared layout. html/template escapes every value, so a name or a reason
// cannot inject markup.
package templates

import (
	"bytes"
	"embed"
	"fmt"
	"html/template"
	"strings"
)

// The kinds of message, one template each.
const (
	Welcome          = "welcome"
	TransferSent     = "transfer_sent"
	TransferReceived = "transfer_received"
	TransferReversed = "transfer_reversed"
)

//go:embed messages/*.html
var files embed.FS

// kinds holds the parsed template of each kind, each one the layout with its own subject and body.
var kinds = func() map[string]*template.Template {
	parsed := map[string]*template.Template{}

	for _, kind := range []string{Welcome, TransferSent, TransferReceived, TransferReversed} {
		parsed[kind] = template.Must(template.ParseFS(files, "messages/layout.html", "messages/"+kind+".html"))
	}

	return parsed
}()

// Data is what a message may say.
type Data struct {
	// The name of the recipient.
	Name string
	// Their account.
	AccountID string
	// An amount, already formatted, e.g. R$ 15,00.
	Amount string
	// The other account of a transfer.
	Counterparty string
	// Why a transfer was reversed.
	Reason string
	// What the message is about, e.g. the id of the transfer, for support.
	Reference string
}

// Render writes the subject and the HTML of a message.
//
// It fails for an unknown kind or a template that fails.
func Render(kind string, data Data) (subject, html string, err error) {
	tmpl, ok := kinds[kind]
	if !ok {
		return "", "", fmt.Errorf("no template for %q", kind)
	}

	var subjectBuffer, htmlBuffer bytes.Buffer

	if err := tmpl.ExecuteTemplate(&subjectBuffer, "subject", data); err != nil {
		return "", "", fmt.Errorf("failed to render the subject of %s: %w", kind, err)
	}

	if err := tmpl.ExecuteTemplate(&htmlBuffer, "layout", data); err != nil {
		return "", "", fmt.Errorf("failed to render %s: %w", kind, err)
	}

	return strings.TrimSpace(subjectBuffer.String()), htmlBuffer.String(), nil
}
