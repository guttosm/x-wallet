// Package logtest reads what the service logs, for its tests.
package logtest

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"sync"

	"github.com/guttosm/x-wallet/pkg/logger"
)

// Recorder keeps every line logged by a test binary.
//
// The default logger belongs to the process, so one Recorder serves the parallel tests of a package:
// each test looks for the lines of its own ids.
type Recorder struct {
	mu   sync.Mutex
	text bytes.Buffer
}

// Install makes a new Recorder the default logger. Call it in TestMain, before any test runs.
func Install() *Recorder {
	recorder := &Recorder{}
	slog.SetDefault(logger.New(recorder, "notification-service"))

	return recorder
}

// Write keeps a line, as the output of the logger.
func (r *Recorder) Write(line []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.text.Write(line)
}

// Text returns everything that was logged, by every test.
func (r *Recorder) Text() string {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.text.String()
}

// With returns the lines whose field has the value, oldest first.
func (r *Recorder) With(field, value string) []map[string]any {
	var found []map[string]any

	for line := range strings.Lines(r.Text()) {
		var fields map[string]any
		if json.Unmarshal([]byte(line), &fields) == nil && fields[field] == value {
			found = append(found, fields)
		}
	}

	return found
}

// Decisions returns the messages of the decision lines among With, oldest first.
func (r *Recorder) Decisions(field, value string) []string {
	var messages []string

	for _, line := range r.With(field, value) {
		if line[logger.EventNameKey] != nil {
			messages = append(messages, line["msg"].(string))
		}
	}

	return messages
}
