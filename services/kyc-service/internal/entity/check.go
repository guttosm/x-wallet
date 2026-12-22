package entity

import "time"

// Check is the decision of the KYC check of one onboarding.
type Check struct {
	// The onboarding.
	OnboardingID string
	// The hash of the CPF that was checked.
	CPFHash string
	// What was decided.
	Decision Decision
	// When.
	CheckedAt time.Time
}
