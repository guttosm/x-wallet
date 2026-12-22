package middleware

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"reflect"
	"strings"

	"github.com/gin-gonic/gin/binding"
	"github.com/go-playground/validator/v10"
)

// The validator of gin names a field as the client does, by its JSON name. It is one per process and
// remembers the names of a type from its first use, so this runs before any request.
func init() {
	if engine, ok := binding.Validator.Engine().(*validator.Validate); ok {
		engine.RegisterTagNameFunc(jsonName)
	}
}

// jsonName returns the name of a field in JSON. An empty name leaves the one of the Go field.
func jsonName(field reflect.StructField) string {
	name, _, _ := strings.Cut(field.Tag.Get("json"), ",")
	if name == "-" {
		return ""
	}

	return name
}

// summaryOf tells what is wrong with a request, from the error that refused it.
//
// It returns pairs of a field and a rule, as "from: required; amount: gt", with no value and no name
// of a Go type. It returns an empty text for an error that is not known to be clean.
func summaryOf(err error) string {
	var (
		detail    *detailError
		fields    validator.ValidationErrors
		wrongType *json.UnmarshalTypeError
		syntax    *json.SyntaxError
		tooLarge  *http.MaxBytesError
	)

	switch {
	case err == nil:
		return ""
	case errors.As(err, &detail):
		return detail.text
	case errors.As(err, &fields):
		return fieldRules(fields)
	case errors.As(err, &wrongType):
		return fieldPath(wrongType.Field) + ": wrong type"
	case errors.As(err, &tooLarge):
		return "body: too large"
	case errors.Is(err, io.EOF):
		return "body: required"
	case errors.As(err, &syntax), errors.Is(err, io.ErrUnexpectedEOF):
		return "body: not valid JSON"
	}

	return ""
}

// fieldRules lists the fields that broke a rule, with the rule.
func fieldRules(fields validator.ValidationErrors) string {
	var text strings.Builder

	for i, field := range fields {
		if i > 0 {
			text.WriteString("; ")
		}

		// An element of a list or a map comes with its index or key: items[3]
		name, _, _ := strings.Cut(field.Field(), "[")

		text.WriteString(cleanName(name))
		text.WriteString(": ")
		text.WriteString(field.Tag())
	}

	return text.String()
}

// fieldPath cleans the path of a field, such as address.street. An empty one is the whole body.
func fieldPath(path string) string {
	if path == "" {
		return "body"
	}

	names := strings.Split(path, ".")
	for i, name := range names {
		names[i] = cleanName(name)
	}

	return strings.Join(names, ".")
}
