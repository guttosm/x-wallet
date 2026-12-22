package logger_test

import (
	"bytes"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"log/slog"
	"strconv"
	"testing"

	"github.com/guttosm/x-wallet/pkg/logger"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNew_RedactsSensitiveAttributes(t *testing.T) {
	t.Parallel()

	const marker = "MARKER"

	tests := []struct {
		name     string
		write    func(log *slog.Logger)
		redacted bool
	}{
		{name: "password", write: func(log *slog.Logger) { log.Info("x", "password", marker) }, redacted: true},
		{name: "a segment after a dot", write: func(log *slog.Logger) { log.Info("x", "user.email", marker) }, redacted: true},
		{name: "a segment after an underscore", write: func(log *slog.Logger) { log.Info("x", "access_token", marker) }, redacted: true},
		{name: "a segment before a hyphen", write: func(log *slog.Logger) { log.Info("x", "Secret-Key", marker) }, redacted: true},
		{name: "in any case", write: func(log *slog.Logger) { log.Info("x", "AUTHORIZATION", marker) }, redacted: true},
		{name: "a value that is not text", write: func(log *slog.Logger) { log.Info("x", "cpf", []string{marker}) }, redacted: true},
		{name: "in a group", write: func(log *slog.Logger) { log.Info("x", slog.Group("user", "cpf", marker)) }, redacted: true},
		{name: "a group with the name", write: func(log *slog.Logger) { log.Info("x", slog.Group("token", "value", marker)) }, redacted: true},
		{name: "With", write: func(log *slog.Logger) { log.With("password", marker).Info("x") }, redacted: true},
		{name: "WithGroup", write: func(log *slog.Logger) { log.WithGroup("secret").Info("x", "value", marker) }, redacted: true},
		{name: "an error loses what it quotes", write: func(log *slog.Logger) { log.Info("x", "error", errors.New(marker+"@example.com")) }, redacted: true},
		{name: "a word that only contains one", write: func(log *slog.Logger) { log.Info("x", "tokens", marker, "secretary", marker) }},
		{name: "an ordinary error", write: func(log *slog.Logger) { log.Info("x", "error", errors.New(marker)) }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var buffer bytes.Buffer
			tt.write(logger.New(&buffer, "test-service"))

			if tt.redacted {
				assert.NotContains(t, buffer.String(), marker)
				assert.Contains(t, buffer.String(), logger.Redacted)
			} else {
				assert.Contains(t, buffer.String(), marker)
				assert.NotContains(t, buffer.String(), logger.Redacted)
			}
		})
	}
}

// Every name declared in fields.go must reach the log, also the ones added later.
func TestNew_KeepsTheStandardFields(t *testing.T) {
	t.Parallel()

	file, err := parser.ParseFile(token.NewFileSet(), "fields.go", nil, 0)
	require.NoError(t, err)

	var names []string

	ast.Inspect(file, func(node ast.Node) bool {
		if literal, ok := node.(*ast.BasicLit); ok && literal.Kind == token.STRING {
			name, err := strconv.Unquote(literal.Value)
			require.NoError(t, err)

			names = append(names, name)
		}

		return true
	})

	require.Greater(t, len(names), 30)

	for _, name := range names {
		var buffer bytes.Buffer

		logger.New(&buffer, "test-service").Info("x", name, "kept")

		assert.Contains(t, buffer.String(), strconv.Quote(name)+`:"kept"`)
	}
}

func TestParseDeployment(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		attributes string
		want       logger.Deployment
	}{
		{name: "not set", want: logger.Deployment{Env: "local", Version: "dev"}},
		{
			name:       "both",
			attributes: "deployment.environment.name=x,deployment.environment=staging, service.version=1.4.0",
			want:       logger.Deployment{Env: "staging", Version: "1.4.0"},
		},
		{name: "blank values", attributes: "deployment.environment=,service.version= ", want: logger.Deployment{Env: "local", Version: "dev"}},
		{name: "encoded", attributes: "service.version=1.4%2B7", want: logger.Deployment{Env: "local", Version: "1.4+7"}},
		{name: "not pairs", attributes: ",,service.version,=", want: logger.Deployment{Env: "local", Version: "dev"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, logger.ParseDeployment(tt.attributes))
		})
	}
}

func TestNew_NamesTheDeployment(t *testing.T) {
	t.Parallel()

	var buffer bytes.Buffer
	logger.New(&buffer, "test-service", logger.WithDeployment(logger.Deployment{Env: "staging", Version: "1.4.0"})).Info("x")

	record := decode(t, &buffer)
	assert.Equal(t, "staging", record[logger.EnvKey])
	assert.Equal(t, "1.4.0", record[logger.VersionKey])
}

func BenchmarkLogger(b *testing.B) {
	log := logger.New(discard{}, "test-service")
	b.ReportAllocs()

	for b.Loop() {
		log.Info("x", slog.String(logger.HTTPRouteKey, "/transfers"), slog.Int(logger.HTTPStatusCodeKey, 200))
	}
}

// discard is a writer that is not io.Discard, for which slog would skip the work.
type discard struct{}

func (discard) Write(p []byte) (int, error) { return len(p), nil }
