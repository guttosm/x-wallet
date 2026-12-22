// Package config loads the configuration of the identity-service.
package config

import (
	"errors"
	"fmt"
	"log/slog"

	"github.com/guttosm/x-wallet/pkg/bootstrap"
	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/spf13/viper"
)

// DefaultRealm is the realm of the wallet in Keycloak.
const DefaultRealm = "wallet"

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
	// Where Keycloak listens, as this service reaches it, e.g. http://keycloak:8080.
	KeycloakURL string
	// The realm of the wallet.
	KeycloakRealm string
	// The confidential client whose service account manages the users.
	KeycloakClientID string
	// Its secret.
	KeycloakClientSecret string
}

// Load loads the application configuration from the .env file or environment variables.
//
// The error names every required setting that is missing and every value that is not valid, all at
// once.
func Load() (*Config, error) {
	viper.SetConfigFile(".env")
	viper.SetConfigType("env")
	viper.AutomaticEnv()
	viper.SetDefault("KEYCLOAK_REALM", DefaultRealm)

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
		ServerPort:           viper.GetString("SERVER_PORT"),
		DatabaseURL:          viper.GetString("DATABASE_URL"),
		KafkaBrokers:         bootstrap.SplitList(viper.GetString("KAFKA_BROKERS")),
		KafkaTLS:             kafkaTLS,
		LogLevel:             logLevel,
		KeycloakURL:          viper.GetString("KEYCLOAK_URL"),
		KeycloakRealm:        viper.GetString("KEYCLOAK_REALM"),
		KeycloakClientID:     viper.GetString("KEYCLOAK_CLIENT_ID"),
		KeycloakClientSecret: viper.GetString("KEYCLOAK_CLIENT_SECRET"),
	}

	errMissing := bootstrap.RequireSettings(map[string]bool{
		"SERVER_PORT":            cfg.ServerPort != "",
		"DATABASE_URL":           cfg.DatabaseURL != "",
		"KAFKA_BROKERS":          len(cfg.KafkaBrokers) > 0,
		"KEYCLOAK_URL":           cfg.KeycloakURL != "",
		"KEYCLOAK_CLIENT_ID":     cfg.KeycloakClientID != "",
		"KEYCLOAK_CLIENT_SECRET": cfg.KeycloakClientSecret != "",
	})

	if err := errors.Join(errMissing, errLevel, errKafkaTLS); err != nil {
		return nil, fmt.Errorf("invalid configuration: %w", err)
	}

	return cfg, nil
}
