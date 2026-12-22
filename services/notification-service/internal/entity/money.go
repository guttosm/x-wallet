// Package entity holds what the notifications say.
package entity

import (
	"fmt"
	"strings"
)

// FormatAmount writes an amount in minor units as a customer reads it.
//
// BRL as in Brazil: R$ 1.234,56. Any other currency with its code: USD 1,234.56.
func FormatAmount(currency string, minor int64) string {
	sign := ""
	if minor < 0 {
		sign, minor = "-", -minor
	}

	whole, cents := groupThousands(minor/100), minor%100

	if currency == "BRL" {
		return fmt.Sprintf("%sR$ %s,%02d", sign, strings.ReplaceAll(whole, ",", "."), cents)
	}

	return fmt.Sprintf("%s%s %s.%02d", sign, currency, whole, cents)
}

// groupThousands writes a whole number with a comma every three digits.
func groupThousands(n int64) string {
	digits := fmt.Sprint(n)

	var builder strings.Builder

	for i, digit := range digits {
		if i > 0 && (len(digits)-i)%3 == 0 {
			builder.WriteByte(',')
		}

		builder.WriteRune(digit)
	}

	return builder.String()
}
