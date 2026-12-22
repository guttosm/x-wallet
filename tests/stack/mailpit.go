package stack

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
)

// mailpitURL is where Mailpit, which keeps the e-mails of the stack, answers on the host.
const mailpitURL = "http://127.0.0.1:8025"

// Email is an e-mail Mailpit received.
type Email struct {
	// The first recipient.
	To string
	// The subject.
	Subject string
}

// EmailsTo waits until Mailpit holds at least n e-mails to an address, and returns them.
//
//   - ctx: the context for the operation. The wait ends with it.
//
// It returns the e-mails to the address, newest first. It fails if they did not arrive when the
// context ends.
func (s *Stack) EmailsTo(ctx context.Context, address string, n int) ([]Email, error) {
	client := &http.Client{Timeout: requestTimeout}

	var found []Email

	err := poll(ctx, func(ctx context.Context) error {
		var answer struct {
			Messages []struct {
				To []struct {
					Address string `json:"Address"`
				} `json:"To"`
				Subject string `json:"Subject"`
			} `json:"messages"`
		}

		query := url.Values{"query": {"to:" + address}}
		if err := get(ctx, client, mailpitURL+"/api/v1/search?"+query.Encode(), &answer); err != nil {
			return err
		}

		found = found[:0]
		for _, message := range answer.Messages {
			if len(message.To) > 0 {
				found = append(found, Email{To: message.To[0].Address, Subject: message.Subject})
			}
		}

		if len(found) < n {
			return fmt.Errorf("%d e-mails to %s, waiting for %d", len(found), address, n)
		}

		return nil
	})

	return found, err
}
