// Package config loads the configuration of the kyc-service.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/guttosm/x-wallet/pkg/bootstrap"
	"github.com/guttosm/x-wallet/pkg/chaos"
	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/spf13/viper"
)

// DefaultCheckLatency is how long the mock document check takes, like a provider called over the network.
const DefaultCheckLatency = 200 * time.Millisecond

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
	// How long the mock document check takes.
	CheckLatency time.Duration
	// Errors injected into the check, retried by the consumer.
	Faults chaos.Faults
	// The share of checks the mock provider never answers, which the saga resends after its
	// deadline.
	TimeoutRate float64
}

// Load loads the application configuration from the .env file or environment variables.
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

	latency, errLatency := bootstrap.ParseDuration("KYC_CHECK_LATENCY", viper.GetString("KYC_CHECK_LATENCY"), DefaultCheckLatency)
	errorRate, errErrorRate := chaos.ParseRate("KYC_FAULT_ERROR_RATE", viper.GetString("KYC_FAULT_ERROR_RATE"))
	timeoutRate, errTimeoutRate := chaos.ParseRate("KYC_FAULT_TIMEOUT_RATE", viper.GetString("KYC_FAULT_TIMEOUT_RATE"))

	cfg := &Config{
		ServerPort:   viper.GetString("SERVER_PORT"),
		DatabaseURL:  viper.GetString("DATABASE_URL"),
		KafkaBrokers: bootstrap.SplitList(viper.GetString("KAFKA_BROKERS")),
		KafkaTLS:     kafkaTLS,
		LogLevel:     logLevel,
		CheckLatency: latency,
		Faults:       chaos.Faults{ErrorRate: errorRate},
		TimeoutRate:  timeoutRate,
	}

	errMissing := bootstrap.RequireSettings(map[string]bool{
		"SERVER_PORT":   cfg.ServerPort != "",
		"DATABASE_URL":  cfg.DatabaseURL != "",
		"KAFKA_BROKERS": len(cfg.KafkaBrokers) > 0,
	})

	if err := errors.Join(errMissing, errLevel, errKafkaTLS, errLatency, errErrorRate, errTimeoutRate); err != nil {
		return nil, fmt.Errorf("invalid configuration: %w", err)
	}

	return cfg, nil
}
