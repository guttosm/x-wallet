// Package config loads the configuration of the notification-service.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/guttosm/x-wallet/pkg/bootstrap"
	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/spf13/viper"
)

// The defaults of the sender.
const (
	DefaultMailFrom     = "X Wallet <no-reply@x-wallet.local>"
	DefaultSendInterval = 2 * time.Second

	// MailTransportSMTP sends the e-mails to an SMTP server, SMTP_ADDR.
	MailTransportSMTP = "smtp"
	// MailTransportSES sends the e-mails through the Amazon SES API.
	MailTransportSES = "ses"
)

// Config holds the application configuration.
type Config struct {
	// The port on which the server will run.
	ServerPort string
	// The PostgreSQL connection URL of the database owned by this service.
	DatabaseURL string
	// The Kafka bootstrap brokers.
	KafkaBrokers []string
	// Whether the connections to Kafka use TLS.
	KafkaTLS bool
	// The least severe level that is logged.
	LogLevel slog.Level
	// How e-mails leave: smtp (default; Mailpit in the Compose stack) or ses (Amazon SES API, with
	// the AWS credentials and region of the environment, as EKS Pod Identity gives them).
	MailTransport string
	// The SMTP server, host:port. Required with the smtp transport.
	SMTPAddr string
	// The sender of the e-mails.
	MailFrom string
	// How often the queued e-mails are sent.
	SendInterval time.Duration
}

// Load loads the application configuration from the .env file or environment variables.
//
// The error names every required setting that is missing and every value that is not valid, all at
// once.
func Load() (*Config, error) {
	viper.SetConfigFile(".env")
	viper.SetConfigType("env")
	viper.AutomaticEnv()
	viper.SetDefault("MAIL_FROM", DefaultMailFrom)
	viper.SetDefault("MAIL_TRANSPORT", MailTransportSMTP)

	if err := viper.ReadInConfig(); err == nil {
		slog.Info("File .env loaded")
	} else {
		slog.Info(".env not found. Using environment variables")
	}

	kafkaTLS, errKafkaTLS := bootstrap.ParseBool("KAFKA_TLS", viper.GetString("KAFKA_TLS"))

	logLevel, errLevel := logger.ParseLevel(viper.GetString("LOG_LEVEL"))
	if errLevel != nil {
		errLevel = fmt.Errorf("LOG_LEVEL: %w", errLevel)
	}

	interval, errInterval := bootstrap.ParseDuration("MAIL_SEND_INTERVAL", viper.GetString("MAIL_SEND_INTERVAL"), DefaultSendInterval)

	cfg := &Config{
		ServerPort:    viper.GetString("SERVER_PORT"),
		DatabaseURL:   viper.GetString("DATABASE_URL"),
		KafkaBrokers:  bootstrap.SplitList(viper.GetString("KAFKA_BROKERS")),
		KafkaTLS:      kafkaTLS,
		LogLevel:      logLevel,
		MailTransport: strings.ToLower(strings.TrimSpace(viper.GetString("MAIL_TRANSPORT"))),
		SMTPAddr:      viper.GetString("SMTP_ADDR"),
		MailFrom:      viper.GetString("MAIL_FROM"),
		SendInterval:  interval,
	}

	errMissing := bootstrap.RequireSettings(map[string]bool{
		"SERVER_PORT":   cfg.ServerPort != "",
		"DATABASE_URL":  cfg.DatabaseURL != "",
		"KAFKA_BROKERS": len(cfg.KafkaBrokers) > 0,
		"SMTP_ADDR":     cfg.MailTransport != MailTransportSMTP || cfg.SMTPAddr != "",
	})

	var errTransport error
	if cfg.MailTransport != MailTransportSMTP && cfg.MailTransport != MailTransportSES {
		errTransport = fmt.Errorf("MAIL_TRANSPORT: %q is neither %s nor %s", cfg.MailTransport, MailTransportSMTP, MailTransportSES)
	}

	if err := errors.Join(errMissing, errLevel, errKafkaTLS, errInterval, errTransport); err != nil {
		return nil, fmt.Errorf("invalid configuration: %w", err)
	}

	return cfg, nil
}
