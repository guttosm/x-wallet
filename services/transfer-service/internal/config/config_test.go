package config

import (
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/guttosm/x-wallet/pkg/bootstrap"
	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// validEnv returns an environment the service starts with, changed by the overrides of a case.
func validEnv(overrides map[string]string) map[string]string {
	env := map[string]string{
		"SERVER_PORT":                "8080",
		"DATABASE_URL":               "postgres://test:test@localhost:5432/test_db?sslmode=disable",
		"KAFKA_BROKERS":              "localhost:9094, localhost:9095",
		"KAFKA_TLS":                  "",
		"AUTH_ISSUER":                "http://localhost:8180/realms/wallet",
		"AUTH_JWKS_URL":              "http://localhost:8180/realms/wallet/protocol/openid-connect/certs",
		"LOG_LEVEL":                  "",
		"TRANSFER_WATCHDOG_INTERVAL": "",
		"TRANSFER_SLA":               "",
	}

	for name, value := range overrides {
		env[name] = value
	}

	return env
}

// The cases run one after the other: they set the environment, which t.Setenv does not allow in
// a parallel test, and Load writes to the viper global.
func TestLoad(t *testing.T) {
	tests := []struct {
		name string
		env  map[string]string
		want Config
	}{
		{
			name: "every setting is present",
			env:  validEnv(nil),
			want: Config{
				ServerPort:   "8080",
				DatabaseURL:  "postgres://test:test@localhost:5432/test_db?sslmode=disable",
				KafkaBrokers: []string{"localhost:9094", "localhost:9095"},
				AuthIssuer:   "http://localhost:8180/realms/wallet",
				AuthJWKSURL:  "http://localhost:8180/realms/wallet/protocol/openid-connect/certs",

				LogLevel:         slog.LevelInfo,
				WatchdogInterval: DefaultWatchdogInterval,
				TransferSLA:      DefaultTransferSLA,
			},
		},
		{
			name: "with a log level",
			env:  validEnv(map[string]string{"LOG_LEVEL": "debug"}),
			want: Config{
				ServerPort:   "8080",
				DatabaseURL:  "postgres://test:test@localhost:5432/test_db?sslmode=disable",
				KafkaBrokers: []string{"localhost:9094", "localhost:9095"},
				AuthIssuer:   "http://localhost:8180/realms/wallet",
				AuthJWKSURL:  "http://localhost:8180/realms/wallet/protocol/openid-connect/certs",

				LogLevel:         slog.LevelDebug,
				WatchdogInterval: DefaultWatchdogInterval,
				TransferSLA:      DefaultTransferSLA,
			},
		},
		{
			name: "with the watchdog set, or turned off",
			env:  validEnv(map[string]string{"TRANSFER_WATCHDOG_INTERVAL": "10s", "TRANSFER_SLA": "0"}),
			want: Config{
				ServerPort:   "8080",
				DatabaseURL:  "postgres://test:test@localhost:5432/test_db?sslmode=disable",
				KafkaBrokers: []string{"localhost:9094", "localhost:9095"},
				AuthIssuer:   "http://localhost:8180/realms/wallet",
				AuthJWKSURL:  "http://localhost:8180/realms/wallet/protocol/openid-connect/certs",

				LogLevel:         slog.LevelInfo,
				WatchdogInterval: 10 * time.Second,
				TransferSLA:      0,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for name, value := range tt.env {
				t.Setenv(name, value)
			}

			// Reset viper to avoid conflicts with other tests
			viper.Reset()

			cfg, err := Load()

			require.NoError(t, err)
			assert.Equal(t, tt.want, *cfg)
		})
	}
}

// A service that lacks a setting does not start: it says what is missing, all of it at once.
// Sequential for the same reason as TestLoad.
func TestLoad_InvalidConfiguration(t *testing.T) {
	tests := []struct {
		name      string
		env       map[string]string
		wantErrIs []error
		wantErr   string
	}{
		{
			name:      "without SERVER_PORT",
			env:       validEnv(map[string]string{"SERVER_PORT": ""}),
			wantErrIs: []error{bootstrap.ErrMissingSettings},
			wantErr:   "invalid configuration: missing required settings: SERVER_PORT",
		},
		{
			name:      "without DATABASE_URL",
			env:       validEnv(map[string]string{"DATABASE_URL": ""}),
			wantErrIs: []error{bootstrap.ErrMissingSettings},
			wantErr:   "invalid configuration: missing required settings: DATABASE_URL",
		},
		{
			name:      "without KAFKA_BROKERS",
			env:       validEnv(map[string]string{"KAFKA_BROKERS": ""}),
			wantErrIs: []error{bootstrap.ErrMissingSettings},
			wantErr:   "invalid configuration: missing required settings: KAFKA_BROKERS",
		},
		{
			name:      "with KAFKA_BROKERS that lists no broker",
			env:       validEnv(map[string]string{"KAFKA_BROKERS": " , "}),
			wantErrIs: []error{bootstrap.ErrMissingSettings},
			wantErr:   "invalid configuration: missing required settings: KAFKA_BROKERS",
		},
		{
			name:      "without any setting",
			env:       validEnv(map[string]string{"SERVER_PORT": "", "DATABASE_URL": "", "KAFKA_BROKERS": ""}),
			wantErrIs: []error{bootstrap.ErrMissingSettings},
			wantErr:   "invalid configuration: missing required settings: DATABASE_URL, KAFKA_BROKERS, SERVER_PORT",
		},
		{
			name:      "with a log level that does not exist",
			env:       validEnv(map[string]string{"LOG_LEVEL": "verbose"}),
			wantErrIs: []error{logger.ErrInvalidLevel},
			wantErr:   `invalid configuration: LOG_LEVEL: invalid log level: "verbose" (use debug, info, warn or error)`,
		},
		{
			name:      "with an SLA that is not a duration",
			env:       validEnv(map[string]string{"TRANSFER_SLA": "two minutes"}),
			wantErrIs: []error{bootstrap.ErrInvalidDuration},
			wantErr:   `invalid configuration: TRANSFER_SLA: invalid duration: "two minutes" (use a duration such as 90s, 1m or 1h, or 0 to turn it off)`,
		},
		{
			// Both problems are reported in the same start
			name:      "without a setting and with a log level that does not exist",
			env:       validEnv(map[string]string{"DATABASE_URL": "", "LOG_LEVEL": "verbose"}),
			wantErrIs: []error{bootstrap.ErrMissingSettings, logger.ErrInvalidLevel},
			wantErr: "invalid configuration: missing required settings: DATABASE_URL\n" +
				`LOG_LEVEL: invalid log level: "verbose" (use debug, info, warn or error)`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for name, value := range tt.env {
				t.Setenv(name, value)
			}

			// Reset viper to avoid conflicts with other tests
			viper.Reset()

			cfg, err := Load()

			assert.Nil(t, cfg)
			require.EqualError(t, err, tt.wantErr)

			for _, target := range tt.wantErrIs {
				assert.ErrorIs(t, err, target)
			}
		})
	}
}

// envFile is a .env with what the service cannot run without, and TLS to Kafka.
const envFile = `SERVER_PORT=8080
DATABASE_URL=postgres://test:test@localhost:5432/test_db?sslmode=disable
KAFKA_BROKERS=localhost:9094
KAFKA_TLS=true
AUTH_ISSUER=http://file/realms/wallet
AUTH_JWKS_URL=http://file/certs
`

// loadWith loads the configuration from a .env and the environment given. A name that the environment
// does not have counts as not set, whatever the shell that runs the tests has.
func loadWith(t *testing.T, file string, env map[string]string) (*Config, error) {
	t.Helper()

	for _, name := range []string{"SERVER_PORT", "DATABASE_URL", "KAFKA_BROKERS", "KAFKA_TLS", "AUTH_ISSUER", "AUTH_JWKS_URL"} {
		t.Setenv(name, env[name])
	}

	t.Chdir(t.TempDir())
	require.NoError(t, os.WriteFile(".env", []byte(file), 0o600))

	viper.Reset()

	return Load()
}

// Sequential: it sets the environment and the working directory, and Load writes to the viper global.
//
//nolint:paralleltest // loadWith sets the environment, which t.Setenv does not allow in a parallel test
func TestLoad_EnvFile(t *testing.T) {
	tests := []struct {
		name string
		env  map[string]string
		want func(*Config)
	}{
		{name: "the file alone", want: func(*Config) {}},
		{
			name: "the environment wins over the file",
			env:  map[string]string{"KAFKA_TLS": "false", "AUTH_ISSUER": "http://env/realms/wallet", "AUTH_JWKS_URL": "http://env/certs"},
			want: func(c *Config) {
				c.KafkaTLS, c.AuthIssuer, c.AuthJWKSURL = false, "http://env/realms/wallet", "http://env/certs"
			},
		},
		{
			name: "one from the environment and the other from the file",
			env:  map[string]string{"AUTH_JWKS_URL": "http://env/certs"},
			want: func(c *Config) { c.AuthJWKSURL = "http://env/certs" },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg, err := loadWith(t, envFile, tt.env)
			require.NoError(t, err)

			want := Config{KafkaTLS: true, AuthIssuer: "http://file/realms/wallet", AuthJWKSURL: "http://file/certs"}
			tt.want(&want)

			assert.Equal(t, want, Config{KafkaTLS: cfg.KafkaTLS, AuthIssuer: cfg.AuthIssuer, AuthJWKSURL: cfg.AuthJWKSURL})
		})
	}
}

// A value that is not a boolean must not leave the connections to Kafka in plaintext.
//
//nolint:paralleltest // loadWith sets the environment, which t.Setenv does not allow in a parallel test
func TestLoad_InvalidKafkaTLS(t *testing.T) {
	cfg, err := loadWith(t, envFile, map[string]string{"KAFKA_TLS": "yes please"})

	assert.Nil(t, cfg)
	require.ErrorIs(t, err, bootstrap.ErrInvalidBool)
	assert.EqualError(t, err, `invalid configuration: KAFKA_TLS: invalid boolean: "yes please" (use true or false)`)
}

// The service has protected routes, so it does not start when it cannot check a token: neither with no
// setting, nor with half of them. Sequential for the same reason as TestLoad_EnvFile.
//
//nolint:paralleltest // loadWith sets the environment, which t.Setenv does not allow in a parallel test
func TestLoad_RequiresTheAuthentication(t *testing.T) {
	const issuer, keys = "AUTH_ISSUER=http://file/realms/wallet\n", "AUTH_JWKS_URL=http://file/certs\n"

	tests := []struct {
		name    string
		without []string
		missing string
	}{
		{name: "none is set", without: []string{issuer, keys}, missing: "AUTH_ISSUER, AUTH_JWKS_URL"},
		{name: "only the issuer", without: []string{keys}, missing: "AUTH_JWKS_URL"},
		{name: "only the keys", without: []string{issuer}, missing: "AUTH_ISSUER"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			file := envFile
			for _, line := range tt.without {
				file = strings.ReplaceAll(file, line, "")
			}

			cfg, err := loadWith(t, file, nil)

			assert.Nil(t, cfg)
			require.ErrorIs(t, err, bootstrap.ErrMissingSettings)
			assert.EqualError(t, err, "invalid configuration: missing required settings: "+tt.missing)
		})
	}
}
