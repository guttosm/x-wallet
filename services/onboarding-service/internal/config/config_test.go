package config

import (
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/guttosm/x-wallet/pkg/bootstrap"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func validEnv(overrides map[string]string) map[string]string {
	env := map[string]string{
		"SERVER_PORT":                  "8080",
		"DATABASE_URL":                 "postgres://test:test@localhost:5432/test_db?sslmode=disable",
		"KAFKA_BROKERS":                "localhost:9094",
		"KAFKA_TLS":                    "",
		"AUTH_ISSUER":                  "http://localhost:8180/realms/wallet",
		"AUTH_JWKS_URL":                "http://localhost:8180/realms/wallet/protocol/openid-connect/certs",
		"LOG_LEVEL":                    "",
		"ONBOARDING_STEP_TIMEOUT":      "",
		"ONBOARDING_MAX_ATTEMPTS":      "",
		"ONBOARDING_DEADLINE_INTERVAL": "",
	}

	for name, value := range overrides {
		env[name] = value
	}

	return env
}

// The cases run one after the other: they set the environment and Load writes to the viper global.
func TestLoad(t *testing.T) {
	tests := []struct {
		name    string
		env     map[string]string
		want    *Config
		wantErr []error
	}{
		{
			name: "the defaults",
			env:  validEnv(nil),
			want: &Config{
				ServerPort: "8080", DatabaseURL: "postgres://test:test@localhost:5432/test_db?sslmode=disable",
				KafkaBrokers: []string{"localhost:9094"},
				AuthIssuer:   "http://localhost:8180/realms/wallet",
				AuthJWKSURL:  "http://localhost:8180/realms/wallet/protocol/openid-connect/certs",
				LogLevel:     slog.LevelInfo,
				StepTimeout:  DefaultStepTimeout, MaxAttempts: DefaultMaxAttempts, DeadlineInterval: DefaultDeadlineInterval,
				TemporalNamespace: "default",
			},
		},
		{
			name: "every setting",
			env: validEnv(map[string]string{
				"ONBOARDING_STEP_TIMEOUT": "10s", "ONBOARDING_MAX_ATTEMPTS": "5", "ONBOARDING_DEADLINE_INTERVAL": "0",
				"TEMPORAL_ADDRESS": "temporal:7233", "TEMPORAL_NAMESPACE": "wallet",
			}),
			want: &Config{
				ServerPort: "8080", DatabaseURL: "postgres://test:test@localhost:5432/test_db?sslmode=disable",
				KafkaBrokers: []string{"localhost:9094"},
				AuthIssuer:   "http://localhost:8180/realms/wallet",
				AuthJWKSURL:  "http://localhost:8180/realms/wallet/protocol/openid-connect/certs",
				LogLevel:     slog.LevelInfo,
				StepTimeout:  10 * time.Second, MaxAttempts: 5, DeadlineInterval: 0,
				TemporalAddress: "temporal:7233", TemporalNamespace: "wallet",
			},
		},
		{name: "no database", env: validEnv(map[string]string{"DATABASE_URL": ""}), wantErr: []error{bootstrap.ErrMissingSettings}},
		{name: "a step that never waits", env: validEnv(map[string]string{"ONBOARDING_STEP_TIMEOUT": "0"}), wantErr: []error{bootstrap.ErrInvalidDuration}},
		{name: "zero attempts", env: validEnv(map[string]string{"ONBOARDING_MAX_ATTEMPTS": "0"}), wantErr: []error{ErrInvalidAttempts}},
		{
			name:    "every problem at once",
			env:     validEnv(map[string]string{"ONBOARDING_MAX_ATTEMPTS": "many", "ONBOARDING_DEADLINE_INTERVAL": "often"}),
			wantErr: []error{ErrInvalidAttempts, bootstrap.ErrInvalidDuration},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for name, value := range tt.env {
				t.Setenv(name, value)
			}

			viper.Reset()

			cfg, err := Load()

			if tt.wantErr != nil {
				for _, want := range tt.wantErr {
					require.ErrorIs(t, err, want)
				}

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, cfg)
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
