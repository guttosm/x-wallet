// Package dto holds the bodies of the onboarding API.
package dto

import "time"

// StartOnboardingRequest is the body of POST /onboardings.
type StartOnboardingRequest struct {
	// Full name of the customer.
	Name string `json:"name" binding:"required,max=200"`
	// E-mail, the username of the login.
	Email string `json:"email" binding:"required,max=254"`
	// CPF, with or without punctuation.
	CPF string `json:"cpf" binding:"required,max=20"`
}

// StartOnboardingResponse is the answer of POST /onboardings.
type StartOnboardingResponse struct {
	// The id of the onboarding, its saga_id.
	OnboardingID string `json:"onboarding_id"`
	// RUNNING.
	Status string `json:"status"`
	// What runs it: saga or temporal.
	Engine string `json:"engine"`
}

// CancelOnboardingRequest is the body of POST /admin/onboardings/{id}/cancel.
type CancelOnboardingRequest struct {
	// Why the operator cancels it.
	Reason string `json:"reason" binding:"max=500"`
}

// HistoryEntryResponse is one thing that happened to an onboarding.
type HistoryEntryResponse struct {
	// The step, e.g. IDENTITY.
	Step string `json:"step"`
	// What happened, e.g. COMMAND_SENT, SUCCEEDED, COMPENSATED.
	Action string `json:"action"`
	// The event or the reason, when there is one.
	Detail string `json:"detail,omitempty"`
	// When.
	At time.Time `json:"at"`
}

// OnboardingResponse is the answer of GET /onboardings/{id}.
type OnboardingResponse struct {
	// The id of the onboarding.
	OnboardingID string `json:"onboarding_id"`
	// What runs it: saga or temporal.
	Engine string `json:"engine"`
	// RUNNING, COMPENSATING, COMPLETED, REJECTED or FAILED.
	Status string `json:"status"`
	// The step it is on: KYC, IDENTITY, WALLET or NOTIFY.
	CurrentStep string `json:"current_step"`
	// The step that failed, once one did.
	FailedStep string `json:"failed_step,omitempty"`
	// Why.
	FailureReason string `json:"failure_reason,omitempty"`
	// The login, once the identity step answered.
	UserID string `json:"user_id,omitempty"`
	// The wallet, once the wallet step answered.
	WalletID string `json:"wallet_id,omitempty"`
	// The ledger account of the wallet.
	AccountID string `json:"account_id,omitempty"`
	// When it started.
	CreatedAt time.Time `json:"created_at"`
	// When it last changed.
	UpdatedAt time.Time `json:"updated_at"`
	// What happened, oldest first.
	History []HistoryEntryResponse `json:"history,omitempty"`
}
