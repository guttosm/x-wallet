// Package config loads the fraud-service configuration.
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

// The limits of the fraud rules that are used when the environment does not set them.
const (
	// defaultMaxTransferAmount is R$ 10.000,00.
	defaultMaxTransferAmount int64 = 1_000_000

	// defaultDailyLimit is R$ 30.000,00.
	defaultDailyLimit int64 = 3_000_000

	defaultVelocityMaxTransfers = 5
	defaultVelocityWindow       = 10 * time.Minute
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
	// The most one transfer may move, in minor units (cents).
	MaxTransferAmount int64
	// The most an account may send in a day, in minor units (cents).
	DailyLimit int64
	// The most transfers an account may make within VelocityWindow.
	VelocityMaxTransfers int
	// The period the velocity rule looks at.
	VelocityWindow time.Duration
	// The least severe level that is logged.
	LogLevel slog.Level
	// Latency and errors injected into the fraud check, for the chaos tests. Off by
	// default.
	Faults chaos.Faults
}

// Load loads the application configuration from the .env file or environment variables.
//
//   - Reads configuration from a .env file if it exists.
//   - Falls back to environment variables if the .env file is not found.
//   - Environment variables take precedence over the .env file.
//   - The limits of the fraud rules have defaults. A value that cannot be read, such as a text
//     where a number is expected, is loaded as zero, which the service refuses to start with.
//   - SERVER_PORT, DATABASE_URL and KAFKA_BROKERS are required. LOG_LEVEL is optional and defaults
//     to info.
//   - Logs whether the .env file was loaded or if environment variables are being used.
//
// The error names every required setting that is missing and every value that is not valid, all at
// once.
func Load() (*Config, error) {
	viper.SetConfigFile(".env")
	viper.SetConfigType("env")
	viper.AutomaticEnv()

	viper.SetDefault("FRAUD_MAX_TRANSFER_AMOUNT", defaultMaxTransferAmount)
	viper.SetDefault("FRAUD_DAILY_LIMIT", defaultDailyLimit)
	viper.SetDefault("FRAUD_VELOCITY_MAX_TRANSFERS", defaultVelocityMaxTransfers)
	viper.SetDefault("FRAUD_VELOCITY_WINDOW", defaultVelocityWindow)

	if err := viper.ReadInConfig(); err == nil {
		slog.Info("File .env loaded")
	} else {
		slog.Info(".env not found. Using environment variables")
	}

	faultLatency, errLatency := bootstrap.ParseDuration("FRAUD_FAULT_LATENCY", viper.GetString("FRAUD_FAULT_LATENCY"), 0)
	faultRate, errRate := chaos.ParseRate("FRAUD_FAULT_ERROR_RATE", viper.GetString("FRAUD_FAULT_ERROR_RATE"))

	kafkaTLS, errKafkaTLS := bootstrap.ParseBool("KAFKA_TLS", viper.GetString("KAFKA_TLS"))

	logLevel, errLevel := logger.ParseLevel(viper.GetString("LOG_LEVEL"))
	if errLevel != nil {
		errLevel = fmt.Errorf("LOG_LEVEL: %w", errLevel)
	}

	cfg := &Config{
		ServerPort:           viper.GetString("SERVER_PORT"),
		DatabaseURL:          viper.GetString("DATABASE_URL"),
		KafkaBrokers:         bootstrap.SplitList(viper.GetString("KAFKA_BROKERS")),
		KafkaTLS:             kafkaTLS,
		MaxTransferAmount:    viper.GetInt64("FRAUD_MAX_TRANSFER_AMOUNT"),
		DailyLimit:           viper.GetInt64("FRAUD_DAILY_LIMIT"),
		VelocityMaxTransfers: viper.GetInt("FRAUD_VELOCITY_MAX_TRANSFERS"),
		VelocityWindow:       viper.GetDuration("FRAUD_VELOCITY_WINDOW"),
		LogLevel:             logLevel,
		Faults:               chaos.Faults{Latency: faultLatency, ErrorRate: faultRate},
	}

	errMissing := bootstrap.RequireSettings(map[string]bool{
		"SERVER_PORT":   cfg.ServerPort != "",
		"DATABASE_URL":  cfg.DatabaseURL != "",
		"KAFKA_BROKERS": len(cfg.KafkaBrokers) > 0,
	})

	if err := errors.Join(errMissing, errLevel, errKafkaTLS, errLatency, errRate); err != nil {
		return nil, fmt.Errorf("invalid configuration: %w", err)
	}

	return cfg, nil
}
