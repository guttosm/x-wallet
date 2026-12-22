package app

import (
	"context"
	"fmt"

	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/sesv2"
	"github.com/guttosm/x-wallet/services/notification-service/internal/config"
	"github.com/guttosm/x-wallet/services/notification-service/internal/mail"
	"github.com/guttosm/x-wallet/services/notification-service/internal/service"
)

// newMailer returns the mailer of the configured transport: SMTP, or the Amazon SES API with the
// AWS credentials and region of the environment.
func newMailer(ctx context.Context, cfg *config.Config) (service.Mailer, error) {
	if cfg.MailTransport != config.MailTransportSES {
		return mail.NewSMTP(cfg.SMTPAddr, cfg.MailFrom), nil
	}

	awsConfig, err := awsconfig.LoadDefaultConfig(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to load the AWS configuration for SES: %w", err)
	}

	return mail.NewSES(sesv2.NewFromConfig(awsConfig), cfg.MailFrom), nil
}
