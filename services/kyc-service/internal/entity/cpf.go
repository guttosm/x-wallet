// Package entity holds the rules of the KYC check.
package entity

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
)

// The reasons a customer is rejected, in words an operator can read.
const (
	ReasonInvalidCPF = "invalid CPF"
	ReasonDenyList   = "CPF on the deny list"
)

// Decision is what the KYC check decided about a customer.
type Decision struct {
	// Whether the customer passed.
	Verified bool
	// Why not, when they did not.
	Reason string
}

// Code returns the reason of a rejection for the log, stable whatever the words of Reason become.
//
// It returns an empty text for a customer that passed.
func (d Decision) Code() string {
	switch d.Reason {
	case ReasonInvalidCPF:
		return "invalid_cpf"
	case ReasonDenyList:
		return "deny_list"
	}

	return ""
}

// Decide checks a CPF.
//
//   - A CPF whose check digits do not match, or with all its digits the same, is rejected as
//     invalid: the check digits of 111.111.111-11 match, and no such CPF is issued.
//   - The document check is a mock with results that can be predicted, for the demo and the
//     end-to-end tests: a valid CPF that ends in 0 is on the deny list and rejected; any other
//     valid CPF passes.
//
// It returns verified, or rejected with the reason.
func Decide(cpf string) Decision {
	digits := onlyDigits(cpf)

	if !ValidCPF(digits) {
		return Decision{Reason: ReasonInvalidCPF}
	}

	if strings.HasSuffix(digits, "0") {
		return Decision{Reason: ReasonDenyList}
	}

	return Decision{Verified: true}
}

// ValidCPF reports whether a CPF has 11 digits, not all the same, and both check digits right.
//
// It returns true for a CPF that can have been issued.
func ValidCPF(cpf string) bool {
	if len(cpf) != 11 || strings.Count(cpf, cpf[:1]) == 11 {
		return false
	}

	for _, r := range cpf {
		if r < '0' || r > '9' {
			return false
		}
	}

	return checkDigit(cpf[:9]) == cpf[9] && checkDigit(cpf[:10]) == cpf[10]
}

// checkDigit computes the next check digit of the leading digits of a CPF: each digit weighed
// from len+1 down to 2, the sum times 10 modulo 11, and 10 counts as 0.
func checkDigit(leading string) byte {
	sum := 0

	for i, r := range leading {
		sum += int(r-'0') * (len(leading) + 1 - i)
	}

	digit := sum * 10 % 11
	if digit == 10 {
		digit = 0
	}

	return byte('0' + digit)
}

// HashCPF returns a hash of a CPF, to recognise it without keeping it.
func HashCPF(cpf string) string {
	sum := sha256.Sum256([]byte(onlyDigits(cpf)))
	return hex.EncodeToString(sum[:])
}

// onlyDigits keeps the digits of a text.
func onlyDigits(text string) string {
	var builder strings.Builder

	for _, r := range text {
		if r >= '0' && r <= '9' {
			builder.WriteRune(r)
		}
	}

	return builder.String()
}
