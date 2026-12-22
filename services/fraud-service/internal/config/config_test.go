package config

import (
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/guttosm/x-wallet/pkg/bootstrap"
	"github.com/guttosm/x-wallet/pkg/chaos"
	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testDatabaseURL = "postgres://test:test@localhost:5432/test_db?sslmode=disable"

// validEnv returns an environment the service starts with, changed by the overrides of a case.
// The limits of the fraud rules are left for the defaults.
func validEnv(overrides map[string]string) map[string]string {
	env := map[string]string{
		"SERVER_PORT":                  "8080",
		"DATABASE_URL":                 testDatabaseURL,
		"KAFKA_BROKERS":                "localhost:9094, localhost:9095",
		"KAFKA_TLS":                    "",
		"LOG_LEVEL":                    "",
		"FRAUD_MAX_TRANSFER_AMOUNT":    "",
		"FRAUD_DAILY_LIMIT":            "",
		"FRAUD_VELOCITY_MAX_TRANSFERS": "",
		"FRAUD_VELOCITY_WINDOW":        "",
		"FRAUD_FAULT_LATENCY":          "",
		"FRAUD_FAULT_ERROR_RATE":       "",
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
			env: validEnv(map[string]string{
				"LOG_LEVEL":                    "warn",
				"FRAUD_MAX_TRANSFER_AMOUNT":    "50000",
				"FRAUD_DAILY_LIMIT":            "200000",
				"FRAUD_VELOCITY_MAX_TRANSFERS": "3",
				"FRAUD_VELOCITY_WINDOW":        "90s",
				"FRAUD_FAULT_LATENCY":          "200ms",
				"FRAUD_FAULT_ERROR_RATE":       "0.25",
			}),
			want: Config{
				ServerPort:           "8080",
				DatabaseURL:          testDatabaseURL,
				KafkaBrokers:         []string{"localhost:9094", "localhost:9095"},
				MaxTransferAmount:    50000,
				DailyLimit:           200000,
				VelocityMaxTransfers: 3,
				VelocityWindow:       90 * time.Second,
				LogLevel:             slog.LevelWarn,
				Faults:               chaos.Faults{Latency: 200 * time.Millisecond, ErrorRate: 0.25},
			},
		},
		{
			// The fraud rules are never left without a limit, and the logs start at info
			name: "only the required settings",
			env:  validEnv(nil),
			want: Config{
				ServerPort:           "8080",
				DatabaseURL:          testDatabaseURL,
				KafkaBrokers:         []string{"localhost:9094", "localhost:9095"},
				MaxTransferAmount:    1_000_000,
				DailyLimit:           3_000_000,
				VelocityMaxTransfers: 5,
				VelocityWindow:       10 * time.Minute,
				LogLevel:             slog.LevelInfo,
			},
		},
		{
			// A limit that cannot be read must not turn into the default: the operator meant something else
			name: "a limit that cannot be read is zero",
			env: validEnv(map[string]string{
				"FRAUD_MAX_TRANSFER_AMOUNT": "ten thousand",
				"FRAUD_VELOCITY_WINDOW":     "soon",
			}),
			want: Config{
				ServerPort:           "8080",
				DatabaseURL:          testDatabaseURL,
				KafkaBrokers:         []string{"localhost:9094", "localhost:9095"},
				MaxTransferAmount:    0,
				DailyLimit:           3_000_000,
				VelocityMaxTransfers: 5,
				VelocityWindow:       0,
				LogLevel:             slog.LevelInfo,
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
			name:      "with a fault rate above one",
			env:       validEnv(map[string]string{"FRAUD_FAULT_ERROR_RATE": "1.5"}),
			wantErrIs: []error{chaos.ErrInvalidRate},
			wantErr:   `invalid configuration: FRAUD_FAULT_ERROR_RATE: invalid rate: "1.5" (use a number from 0 to 1, e.g. 0.2 for one call in five)`,
		},
		{
			name:      "with a fault latency that is not a duration",
			env:       validEnv(map[string]string{"FRAUD_FAULT_LATENCY": "slow"}),
			wantErrIs: []error{bootstrap.ErrInvalidDuration},
			wantErr:   `invalid configuration: FRAUD_FAULT_LATENCY: invalid duration: "slow" (use a duration such as 90s, 1m or 1h, or 0 to turn it off)`,
		},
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
`

// loadWith loads the configuration from a .env and the environment given. A name that the environment
// does not have counts as not set, whatever the shell that runs the tests has.
func loadWith(t *testing.T, file string, env map[string]string) (*Config, error) {
	t.Helper()

	for _, name := range []string{"SERVER_PORT", "DATABASE_URL", "KAFKA_BROKERS", "KAFKA_TLS"} {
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
			env:  map[string]string{"KAFKA_TLS": "false"},
			want: func(c *Config) { c.KafkaTLS = false },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg, err := loadWith(t, envFile, tt.env)
			require.NoError(t, err)

			want := Config{KafkaTLS: true}
			tt.want(&want)

			assert.Equal(t, want, Config{KafkaTLS: cfg.KafkaTLS})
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
