// Package config loads the configuration of the wallet-service.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/guttosm/x-wallet/pkg/bootstrap"
	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/spf13/viper"
)

// DefaultFailureMarker is the text in the name of a customer that makes their wallet fail on purpose.
const DefaultFailureMarker = "wallet-failure"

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
	// Refuse every wallet.
	ForceFailure bool
	// Refuse the wallets of customers whose name contains it. Empty refuses none by name.
	FailureMarker string
}

// Load loads the application configuration from the .env file or environment variables.
//
// The error names every required setting that is missing and every value that is not valid, all at
// once.
func Load() (*Config, error) {
	viper.SetConfigFile(".env")
	viper.SetConfigType("env")
	viper.AutomaticEnv()
	viper.SetDefault("WALLET_FAILURE_MARKER", DefaultFailureMarker)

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

	cfg := &Config{
		ServerPort:    viper.GetString("SERVER_PORT"),
		DatabaseURL:   viper.GetString("DATABASE_URL"),
		KafkaBrokers:  bootstrap.SplitList(viper.GetString("KAFKA_BROKERS")),
		KafkaTLS:      kafkaTLS,
		AuthIssuer:    strings.TrimSpace(viper.GetString("AUTH_ISSUER")),
		AuthJWKSURL:   strings.TrimSpace(viper.GetString("AUTH_JWKS_URL")),
		LogLevel:      logLevel,
		ForceFailure:  viper.GetBool("WALLET_FORCE_FAILURE"),
		FailureMarker: strings.TrimSpace(viper.GetString("WALLET_FAILURE_MARKER")),
	}

	errMissing := bootstrap.RequireSettings(map[string]bool{
		"SERVER_PORT":   cfg.ServerPort != "",
		"DATABASE_URL":  cfg.DatabaseURL != "",
		"KAFKA_BROKERS": len(cfg.KafkaBrokers) > 0,
		// Without them nobody could be told apart and the protected routes would be open
		"AUTH_ISSUER":   cfg.AuthIssuer != "",
		"AUTH_JWKS_URL": cfg.AuthJWKSURL != "",
	})

	if err := errors.Join(errMissing, errLevel, errKafkaTLS); err != nil {
		return nil, fmt.Errorf("invalid configuration: %w", err)
	}

	return cfg, nil
}
