package logger

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
)

// Redacted is written instead of a value that must not reach the log.
const Redacted = "[REDACTED]"

// guard is the last step before an attribute is written.
//
//   - An attribute with a sensitive name, or inside a group with one, is written as Redacted.
//   - An error is written as Cause gives it, without the values its text may quote.
//
// It is a safety net: it sees names and errors, and not a value written under a harmless name, inside
// a struct or in the message of a line. What must not be logged must not be given to the logger.
func guard(groups []string, attr slog.Attr) slog.Attr {
	if isSensitive(attr.Key) {
		return slog.String(attr.Key, Redacted)
	}

	for _, group := range groups {
		if isSensitive(group) {
			return slog.String(attr.Key, Redacted)
		}
	}

	if attr.Value.Kind() == slog.KindAny {
		if err, ok := attr.Value.Any().(error); ok {
			return slog.String(attr.Key, Cause(err))
		}
	}

	return attr
}

// isSensitive reports whether a segment of the name, between dots, underscores and hyphens, is a word
// that names a secret or personal data. It runs for every attribute of every line.
func isSensitive(name string) bool {
	start := 0

	for i := range len(name) {
		if c := name[i]; c == '.' || c == '_' || c == '-' {
			if isSensitiveWord(name[start:i]) {
				return true
			}

			start = i + 1
		}
	}

	return isSensitiveWord(name[start:])
}

func isSensitiveWord(word string) bool {
	switch len(word) {
	case len("cpf"):
		return strings.EqualFold(word, "cpf")
	case len("token"): // and email
		return strings.EqualFold(word, "token") || strings.EqualFold(word, "email")
	case len("secret"):
		return strings.EqualFold(word, "secret")
	case len("password"):
		return strings.EqualFold(word, "password")
	case len("authorization"):
		return strings.EqualFold(word, "authorization")
	}

	return false
}

var (
	// quoted is all there is between the first quote of a text and the last one. PostgreSQL does not
	// escape the quotes of the value it repeats, so where the value ends cannot be told.
	quoted = regexp.MustCompile(`(?s)".*"`)

	// address is an e-mail address, or the user and password of a connection string. What comes before
	// the @ may have apostrophes inside, as o'brien, or be in quotes.
	address = regexp.MustCompile(`(?:"(?:[^"\\]|\\.)*"|[^\s"'<>(),;]+(?:'+[^\s"'<>(),;]+)*'*)@[^\s"'<>(),;]+`)

	// fieldName is a name that is safe to log: nothing with spaces, dots or an @.
	fieldName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_-]{0,63}$`)
)

// Cause returns the text of an error for the log, without the values it may quote.
//
//   - The errors that repeat what they were given lose it: a failed HTTP call keeps the host and
//     loses the rest of its URL, and a text that could not be read as a number, as a time, as JSON of
//     the right type, by PostgreSQL or as the payload of an event is left out.
//   - E-mail addresses are removed from any error.
//   - Any other text stays as it is, so an error created in this repository must not carry a value of
//     a request.
//   - The logger applies it to every attribute that holds an error. Call it only to build a text.
//
// It returns an empty text for a nil error.
func Cause(err error) (text string) {
	if err == nil {
		return ""
	}

	// The error of a nil pointer panics when it is read, and a log line must not
	defer func() {
		if recover() != nil {
			text = "error without a text"
		}
	}()

	text = err.Error()

	var call *url.Error
	if errors.As(err, &call) {
		text = strings.ReplaceAll(text, strconv.Quote(call.URL), hostOf(call.URL))
		text = strings.ReplaceAll(text, call.URL, hostOf(call.URL))
	}

	var wrongType *json.UnmarshalTypeError
	if errors.As(err, &wrongType) {
		text = strings.ReplaceAll(text, wrongType.Error(), wrongTypeText(wrongType))
	}

	if quotesItsInput(err) {
		text = quoted.ReplaceAllString(text, Redacted)
	}

	// protojson writes the value it refused, with or without quotes, at the end of its text
	if errors.Is(err, proto.Error) {
		if before, _, found := strings.Cut(text, "proto:"); found {
			text = before + "proto: payload not readable"
		}
	}

	if strings.Contains(text, "@") {
		text = address.ReplaceAllString(text, Redacted)
	}

	return text
}

// quotesItsInput reports whether the text of the error repeats, in quotes, a value it was given.
func quotesItsInput(err error) bool {
	var (
		number *strconv.NumError
		moment *time.ParseError
	)

	if errors.As(err, &number) || errors.As(err, &moment) {
		return true
	}

	// Class 22 of PostgreSQL is a value the database could not read
	var database interface{ SQLState() string }

	return errors.As(err, &database) && strings.HasPrefix(database.SQLState(), "22")
}

// wrongTypeText tells what a JSON document has in the wrong place, as "json: cannot unmarshal number at
// Envelope.version into int", without the number and without the path below the first field, which may
// have the keys of a map in it.
func wrongTypeText(err *json.UnmarshalTypeError) string {
	kind, _, _ := strings.Cut(err.Value, " ")

	place := err.Struct
	if field, _, _ := strings.Cut(err.Field, "."); fieldName.MatchString(field) {
		place += "." + field
	}

	if place != "" {
		place = " at " + place
	}

	return "json: cannot unmarshal " + kind + place + " into " + err.Type.String()
}

// hostOf returns the scheme and the host of a URL. Its path and query may name a customer.
func hostOf(raw string) string {
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Host == "" {
		return Redacted
	}

	return parsed.Scheme + "://" + parsed.Host
}
