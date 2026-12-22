// Package config loads the transfer-service configuration.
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

// The defaults of the transfer watchdog: a transfer normally ends in about a second, and
// one held up by a restarted consumer in about a minute.
const (
	DefaultWatchdogInterval = 30 * time.Second
	DefaultTransferSLA      = 2 * time.Minute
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
	// The issuer the tokens of the callers must name.
	AuthIssuer string
	// Where the signing keys of the issuer are, as the service reaches it.
	AuthJWKSURL string
	// The least severe level that is logged.
	LogLevel slog.Level

	// How often stuck transfers are looked for. Zero turns the watchdog off.
	WatchdogInterval time.Duration
	// How long a transfer may go without moving before it is sent to review. Zero turns the
	// watchdog off.
	TransferSLA time.Duration
}

// Load loads the application configuration from the .env file or environment variables.
//
//   - Reads configuration from a .env file if it exists.
//   - Falls back to environment variables if the .env file is not found.
//   - Environment variables take precedence over the .env file.
//   - SERVER_PORT, DATABASE_URL, KAFKA_BROKERS, AUTH_ISSUER and AUTH_JWKS_URL are required. KAFKA_TLS
//     is optional and off by default. LOG_LEVEL is optional and defaults to info.
//   - Logs whether the .env file was loaded or if environment variables are being used.
//
// The error names every required setting that is missing and every value that is not valid, all at
// once.
func Load() (*Config, error) {
	viper.SetConfigFile(".env")
	viper.SetConfigType("env")
	viper.AutomaticEnv()

	if err := viper.ReadInConfig(); err == nil {
		slog.Info("File .env loaded")
	} else {
		slog.Info(".env not found. Using environment variables")
	}

	watchdogInterval, errInterval := bootstrap.ParseDuration("TRANSFER_WATCHDOG_INTERVAL", viper.GetString("TRANSFER_WATCHDOG_INTERVAL"), DefaultWatchdogInterval)
	transferSLA, errSLA := bootstrap.ParseDuration("TRANSFER_SLA", viper.GetString("TRANSFER_SLA"), DefaultTransferSLA)

	kafkaTLS, errKafkaTLS := bootstrap.ParseBool("KAFKA_TLS", viper.GetString("KAFKA_TLS"))

	logLevel, errLevel := logger.ParseLevel(viper.GetString("LOG_LEVEL"))
	if errLevel != nil {
		errLevel = fmt.Errorf("LOG_LEVEL: %w", errLevel)
	}

	cfg := &Config{
		ServerPort:       viper.GetString("SERVER_PORT"),
		DatabaseURL:      viper.GetString("DATABASE_URL"),
		KafkaBrokers:     bootstrap.SplitList(viper.GetString("KAFKA_BROKERS")),
		KafkaTLS:         kafkaTLS,
		AuthIssuer:       strings.TrimSpace(viper.GetString("AUTH_ISSUER")),
		AuthJWKSURL:      strings.TrimSpace(viper.GetString("AUTH_JWKS_URL")),
		LogLevel:         logLevel,
		WatchdogInterval: watchdogInterval,
		TransferSLA:      transferSLA,
	}

	errMissing := bootstrap.RequireSettings(map[string]bool{
		"SERVER_PORT":   cfg.ServerPort != "",
		"DATABASE_URL":  cfg.DatabaseURL != "",
		"KAFKA_BROKERS": len(cfg.KafkaBrokers) > 0,
		// Without them nobody could be told apart and the protected routes would be open
		"AUTH_ISSUER":   cfg.AuthIssuer != "",
		"AUTH_JWKS_URL": cfg.AuthJWKSURL != "",
	})

	if err := errors.Join(errMissing, errLevel, errKafkaTLS, errInterval, errSLA); err != nil {
		return nil, fmt.Errorf("invalid configuration: %w", err)
	}

	return cfg, nil
}
