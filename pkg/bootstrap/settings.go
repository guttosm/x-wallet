package bootstrap

import (
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

// ErrMissingSettings is returned when the environment lacks a setting the service cannot run without.
var ErrMissingSettings = errors.New("missing required settings")

// RequireSettings checks that every required setting has a value.
//
// Every setting that is missing is named, in alphabetical order, so the operator fixes them all at
// once instead of one start at a time.
//
// The error is ErrMissingSettings naming the settings without a value, or nil if there is none.
func RequireSettings(settings map[string]bool) error {
	var missing []string

	for name, set := range settings {
		if !set {
			missing = append(missing, name)
		}
	}

	if len(missing) == 0 {
		return nil
	}

	sort.Strings(missing)

	return fmt.Errorf("%w: %s", ErrMissingSettings, strings.Join(missing, ", "))
}

// SplitList reads a setting that holds a list, such as KAFKA_BROKERS.
//
// It returns the items, without the spaces around them and without the empty ones. Nil if there is
// none.
func SplitList(value string) []string {
	var items []string

	for _, item := range strings.Split(value, ",") {
		if item = strings.TrimSpace(item); item != "" {
			items = append(items, item)
		}
	}

	return items
}

// ErrInvalidDuration is returned for a duration setting that cannot be read or is negative.
var ErrInvalidDuration = errors.New("invalid duration")

// ParseDuration reads a duration setting, such as an interval or a timeout.
//
//   - value: its value, e.g. "90s" or "1m". Blank takes the fallback.
//
// It returns the duration. Zero is allowed: settings use it to turn a feature off. The error is
// ErrInvalidDuration, naming the setting, if the value is not a duration or is negative.
func ParseDuration(name, value string, fallback time.Duration) (time.Duration, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return fallback, nil
	}

	duration, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("%s: %w: %q (use a duration such as 90s, 1m or 1h, or 0 to turn it off)", name, ErrInvalidDuration, value)
	}

	if duration < 0 {
		return 0, fmt.Errorf("%s: %w: %q (it must not be negative, use 0 to turn it off)", name, ErrInvalidDuration, value)
	}

	return duration, nil
}

// ErrInvalidBool is returned for an on or off setting that is neither.
var ErrInvalidBool = errors.New("invalid boolean")

// ParseBool reads a setting that is on or off, such as KAFKA_TLS.
//
//   - value: its value, e.g. "true" or "0". Blank is off.
//
// The error is ErrInvalidBool, naming the setting, if the value is not a boolean: a typo must not
// turn a protection off.
func ParseBool(name, value string) (bool, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return false, nil
	}

	enabled, err := strconv.ParseBool(value)
	if err != nil {
		return false, fmt.Errorf("%s: %w: %q (use true or false)", name, ErrInvalidBool, value)
	}

	return enabled, nil
}
