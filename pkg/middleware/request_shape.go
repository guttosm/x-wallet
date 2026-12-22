package middleware

import (
	"io"
	"slices"
	"strings"
)

const (
	// maxShapeBytes is how much of a body is looked at for the names of its fields.
	maxShapeBytes = 64 << 10

	// maxShapeNames is how many names of fields, or of query parameters, a line lists.
	maxShapeNames = 32

	// maxNameLength is the longest name that is written as it came.
	maxNameLength = 64

	// maxNameDigits is how many digits a name may have. The ids and the documents of the customers
	// have more, and a name of the API has none.
	maxNameDigits = 4

	// accountPrefix starts the id of an account.
	accountPrefix = "acc-"

	// invalidName is written instead of a name that is not one.
	invalidName = "invalid_name"
)

// bodyShape follows the body of a request as the handler reads it, and learns the names of its fields.
//
//   - It never reads by itself, so a handler that reads nothing, or stops at a limit, is not changed.
//   - It keeps no part of the body but the names: each byte is looked at as it goes by.
type bodyShape struct {
	io.ReadCloser

	// How many bytes the handler read.
	bytes int64

	scanner fieldScanner
}

// Read reads from the body, and looks at what was read.
func (b *bodyShape) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)

	if left := maxShapeBytes - b.bytes; n > 0 && left > 0 {
		b.scanner.scan(p[:min(int64(n), left)])
	}

	b.bytes += int64(max(n, 0))

	return n, err
}

// scanState is where in the document a fieldScanner is.
type scanState uint8

const (
	beforeObject scanState = iota
	beforeName             // after { or a comma
	inName
	afterName // before the colon
	inValue
	scanDone // the object ended, or is not one, or is not valid
)

// fieldScanner finds the names of the fields of a JSON object, at its top level only. It takes the
// document in pieces of any size, and checks no more of it than it needs to find the names.
type fieldScanner struct {
	names []string

	// The name being read, up to one byte more than a valid one may have.
	name       [maxNameLength + 1]byte
	nameLength int

	state scanState
	// In a value: how many objects and arrays are open, whether a string is, and whether the last
	// byte of a string was a backslash.
	depth    int
	inString bool
	escaped  bool
}

// scan looks at the next piece of the document.
func (s *fieldScanner) scan(piece []byte) {
	for i := 0; i < len(piece) && s.state != scanDone; i++ {
		// Most of a large body is the inside of strings, where only two bytes mean something
		if s.state == inValue && s.inString && !s.escaped {
			for i < len(piece) && piece[i] != '"' && piece[i] != '\\' {
				i++
			}

			if i == len(piece) {
				return
			}
		}

		s.next(piece[i])
	}
}

// next looks at one byte.
func (s *fieldScanner) next(c byte) {
	switch s.state {
	case inName:
		s.nextOfName(c)
		return
	case inValue:
		s.nextOfValue(c)
		return
	case beforeObject, beforeName, afterName, scanDone:
	}

	switch {
	case c == ' ', c == '\t', c == '\n', c == '\r':
	case s.state == beforeObject && c == '{':
		s.state = beforeName
	case s.state == beforeName && c == '"':
		s.state, s.nameLength, s.escaped = inName, 0, false
	case s.state == afterName && c == ':':
		s.found()
	default:
		s.state = scanDone
	}
}

// nextOfName looks at one byte of a name. An escape makes the name invalid, since no name of the API
// needs one: the backslash stays in it.
func (s *fieldScanner) nextOfName(c byte) {
	if c == '"' && !s.escaped {
		s.state = afterName
		return
	}

	s.escaped = c == '\\' && !s.escaped

	if s.nameLength < len(s.name) {
		s.name[s.nameLength] = c
		s.nameLength++
	}
}

// found keeps the name that was read, now that the colon says it is one.
func (s *fieldScanner) found() {
	s.names = append(s.names, cleanName(string(s.name[:s.nameLength])))
	s.state, s.depth, s.inString, s.escaped = inValue, 0, false, false

	if len(s.names) == maxShapeNames {
		s.state = scanDone
	}
}

// nextOfValue looks at one byte of a value, to find where it ends.
func (s *fieldScanner) nextOfValue(c byte) {
	if s.inString {
		switch {
		case s.escaped:
			s.escaped = false
		case c == '\\':
			s.escaped = true
		case c == '"':
			s.inString = false
		}

		return
	}

	switch c {
	case '"':
		s.inString = true
	case '{', '[':
		s.depth++
	case '}', ']':
		if s.depth == 0 {
			s.state = scanDone
			return
		}

		s.depth--
	case ',':
		if s.depth == 0 {
			s.state = beforeName
		}
	}
}

// cleanName returns the name of a field or of a parameter as a line may write it.
//
// The names come from the client, who can send a value as one. A name is kept only if it looks like
// one of an API: a letter or an underscore, then letters, digits, underscores and hyphens, 64 at most.
// One with more than a few digits, or that starts as the id of an account does, is not kept either.
func cleanName(name string) string {
	if name == "" || len(name) > maxNameLength || strings.HasPrefix(name, accountPrefix) {
		return invalidName
	}

	digits := 0

	for i := range len(name) {
		switch c := name[i]; {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c == '_':
		case i > 0 && c == '-':
		case i > 0 && c >= '0' && c <= '9':
			digits++
		default:
			return invalidName
		}
	}

	if digits > maxNameDigits {
		return invalidName
	}

	return name
}

// queryKeys lists the names of the parameters of a query, once each. One that is percent-encoded is
// an invalid name.
func queryKeys(query string) []string {
	if query == "" {
		return nil
	}

	var names []string

	for pair := range strings.SplitSeq(query, "&") {
		if pair == "" {
			continue
		}

		name, _, _ := strings.Cut(pair, "=")
		if name = cleanName(name); !slices.Contains(names, name) {
			names = append(names, name)
		}

		if len(names) == maxShapeNames {
			break
		}
	}

	return names
}

// contentType returns the type of a body, without its parameters. The client writes the header, so a
// type that no service reads is "other".
func contentType(header string) string {
	if header == "" {
		return ""
	}

	media, _, _ := strings.Cut(header, ";")
	media = strings.TrimSpace(media)

	for _, known := range [...]string{
		"application/json", "application/x-www-form-urlencoded", "multipart/form-data",
		"text/plain", "application/xml", "text/xml", "application/octet-stream",
	} {
		if strings.EqualFold(media, known) {
			return known
		}
	}

	return "other"
}
