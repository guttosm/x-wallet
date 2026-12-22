package mail

import (
	"context"
	netmail "net/mail"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sesv2"
	"github.com/aws/aws-sdk-go-v2/service/sesv2/types"
)

// SESAPI is the part of the Amazon SES v2 client that SES uses.
type SESAPI interface {
	SendEmail(ctx context.Context, params *sesv2.SendEmailInput, optFns ...func(*sesv2.Options)) (*sesv2.SendEmailOutput, error)
}

// SES sends messages through the Amazon SES v2 API, as the same MIME message SMTP writes. In EKS
// the pod gets its AWS credentials from EKS Pod Identity, so no SMTP password exists.
type SES struct {
	client SESAPI

	// from is the sender as the From header shows it; envelope is its bare address, which must be
	// an identity verified in SES.
	from     string
	envelope string
}

// NewSES creates a new instance of SES.
func NewSES(client SESAPI, from string) *SES {
	envelope := from
	if parsed, err := netmail.ParseAddress(from); err == nil {
		envelope = parsed.Address
	}

	return &SES{client: client, from: from, envelope: envelope}
}

// Send sends a message.
func (s *SES) Send(ctx context.Context, message Message) error {
	if strings.ContainsAny(message.To, "\r\n") {
		return ErrInvalidRecipient
	}

	start := time.Now()

	_, err := s.client.SendEmail(ctx, &sesv2.SendEmailInput{
		FromEmailAddress: aws.String(s.envelope),
		Destination:      &types.Destination{ToAddresses: []string{message.To}},
		Content:          &types.EmailContent{Raw: &types.RawMessage{Data: compose(s.from, message)}},
	})
	if err != nil {
		err = &sendError{"mail: SES refused the message", err}
		logFailure(ctx, "ses", start, message.ID, err)

		return err
	}

	return nil
}
