// Package config loads the configuration of the onboarding-service.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/guttosm/x-wallet/pkg/bootstrap"
	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/spf13/viper"
)

// The defaults of the saga deadlines: a step normally answers within a second, and one
// held up by a restarted consumer within about a minute.
const (
	DefaultStepTimeout      = 30 * time.Second
	DefaultMaxAttempts      = 3
	DefaultDeadlineInterval = 5 * time.Second
)

// ErrInvalidAttempts is returned for a number of attempts that is not a whole number of at least one.
var ErrInvalidAttempts = errors.New("invalid number of attempts")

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
	// How long a step waits for its answer before its command is sent again.
	StepTimeout time.Duration
	// How many times the command of a step is sent before the step fails.
	MaxAttempts int
	// How often the deadlines are checked. Zero turns the check off.
	DeadlineInterval time.Duration

	// host:port of the Temporal server. Empty: the Temporal engine is off.
	TemporalAddress string
	// The Temporal namespace of the workflows.
	TemporalNamespace string
}

// Load loads the application configuration from the .env file or environment variables.
//
//   - Reads configuration from a .env file if it exists, and environment variables over it.
//   - SERVER_PORT, DATABASE_URL, KAFKA_BROKERS, AUTH_ISSUER and AUTH_JWKS_URL are required; the rest
//     have defaults.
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

	kafkaTLS, errKafkaTLS := bootstrap.ParseBool("KAFKA_TLS", viper.GetString("KAFKA_TLS"))

	logLevel, errLevel := logger.ParseLevel(viper.GetString("LOG_LEVEL"))
	if errLevel != nil {
		errLevel = fmt.Errorf("LOG_LEVEL: %w", errLevel)
	}

	stepTimeout, errTimeout := bootstrap.ParseDuration("ONBOARDING_STEP_TIMEOUT", viper.GetString("ONBOARDING_STEP_TIMEOUT"), DefaultStepTimeout)
	if errTimeout == nil && stepTimeout == 0 {
		errTimeout = fmt.Errorf("ONBOARDING_STEP_TIMEOUT: %w: a step must wait for some time", bootstrap.ErrInvalidDuration)
	}

	interval, errInterval := bootstrap.ParseDuration("ONBOARDING_DEADLINE_INTERVAL", viper.GetString("ONBOARDING_DEADLINE_INTERVAL"), DefaultDeadlineInterval)
	maxAttempts, errAttempts := parseAttempts(viper.GetString("ONBOARDING_MAX_ATTEMPTS"))

	cfg := &Config{
		ServerPort:       viper.GetString("SERVER_PORT"),
		DatabaseURL:      viper.GetString("DATABASE_URL"),
		KafkaBrokers:     bootstrap.SplitList(viper.GetString("KAFKA_BROKERS")),
		KafkaTLS:         kafkaTLS,
		AuthIssuer:       strings.TrimSpace(viper.GetString("AUTH_ISSUER")),
		AuthJWKSURL:      strings.TrimSpace(viper.GetString("AUTH_JWKS_URL")),
		LogLevel:         logLevel,
		StepTimeout:      stepTimeout,
		MaxAttempts:      maxAttempts,
		DeadlineInterval: interval,

		TemporalAddress:   strings.TrimSpace(viper.GetString("TEMPORAL_ADDRESS")),
		TemporalNamespace: viper.GetString("TEMPORAL_NAMESPACE"),
	}

	if cfg.TemporalNamespace == "" {
		cfg.TemporalNamespace = "default"
	}

	errMissing := bootstrap.RequireSettings(map[string]bool{
		"SERVER_PORT":   cfg.ServerPort != "",
		"DATABASE_URL":  cfg.DatabaseURL != "",
		"KAFKA_BROKERS": len(cfg.KafkaBrokers) > 0,
		// Without them nobody could be told apart and the protected routes would be open
		"AUTH_ISSUER":   cfg.AuthIssuer != "",
		"AUTH_JWKS_URL": cfg.AuthJWKSURL != "",
	})

	if err := errors.Join(errMissing, errLevel, errKafkaTLS, errTimeout, errInterval, errAttempts); err != nil {
		return nil, fmt.Errorf("invalid configuration: %w", err)
	}

	return cfg, nil
}

// parseAttempts reads ONBOARDING_MAX_ATTEMPTS: a whole number of at least one, the default when blank.
func parseAttempts(value string) (int, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return DefaultMaxAttempts, nil
	}

	attempts, err := strconv.Atoi(value)
	if err != nil || attempts < 1 {
		return 0, fmt.Errorf("ONBOARDING_MAX_ATTEMPTS: %w: %q (use a whole number of at least 1)", ErrInvalidAttempts, value)
	}

	return attempts, nil
}
