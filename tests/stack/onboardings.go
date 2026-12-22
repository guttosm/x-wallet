package stack

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
)

// The states of an onboarding, as GET /onboardings/{id} names them (docs/onboarding.md).
const (
	OnboardingCompleted = "COMPLETED"
	OnboardingRejected  = "REJECTED"
	OnboardingFailed    = "FAILED"
)

// OnboardingRequest is the body of POST /onboardings.
type OnboardingRequest struct {
	// Full name of the customer.
	Name string `json:"name"`
	// Their e-mail.
	Email string `json:"email"`
	// Their CPF.
	CPF string `json:"cpf"`
}

// HistoryEntry is one thing that happened to an onboarding.
type HistoryEntry struct {
	// The step, e.g. IDENTITY.
	Step string `json:"step"`
	// What happened, e.g. COMPENSATED.
	Action string `json:"action"`
	// The event or the reason.
	Detail string `json:"detail"`
}

// Onboarding is the answer of GET /onboardings/{id}.
type Onboarding struct {
	// The onboarding.
	ID string `json:"onboarding_id"`
	// What ran it: saga or temporal.
	Engine string `json:"engine"`
	// Its state.
	Status string `json:"status"`
	// The step it is on.
	CurrentStep string `json:"current_step"`
	// The step that failed, once one did.
	FailedStep string `json:"failed_step"`
	// Why.
	FailureReason string `json:"failure_reason"`
	// The login, once the identity step answered.
	UserID string `json:"user_id"`
	// The wallet, once the wallet step answered.
	WalletID string `json:"wallet_id"`
	// The ledger account of the wallet.
	AccountID string `json:"account_id"`
	// What happened, oldest first.
	History []HistoryEntry `json:"history"`
}

// Final reports whether the onboarding is over.
//
// It returns true when it is COMPLETED, REJECTED or FAILED.
func (o *Onboarding) Final() bool {
	return o.Status == OnboardingCompleted || o.Status == OnboardingRejected || o.Status == OnboardingFailed
}

// OnboardingAPI is a client of the onboarding-service.
type OnboardingAPI struct {
	client  *http.Client
	baseURL string
}

// StartOn asks for an onboarding with POST /onboardings, run by an engine: "saga", the default when
// empty, or "temporal".
//
// The error is a *StatusError if the answer is not 202.
func (a *OnboardingAPI) StartOn(ctx context.Context, idempotencyKey string, request OnboardingRequest, engine string) (string, error) {
	body, err := json.Marshal(request)
	if err != nil {
		return "", fmt.Errorf("failed to encode the onboarding: %w", err)
	}

	httpRequest, err := http.NewRequestWithContext(ctx, http.MethodPost, a.baseURL+"/onboardings"+engineQuery(engine), bytes.NewReader(body))
	if err != nil {
		return "", err
	}

	httpRequest.Header.Set("Content-Type", "application/json")
	httpRequest.Header.Set("Idempotency-Key", idempotencyKey)

	var accepted struct {
		OnboardingID string `json:"onboarding_id"`
	}

	if _, err := do(a.client, httpRequest, http.StatusAccepted, &accepted); err != nil {
		return "", err
	}

	return accepted.OnboardingID, nil
}

// Get reads an onboarding with GET /onboardings/{id}.
//
// The error is a *StatusError if the answer is not 200.
func (a *OnboardingAPI) Get(ctx context.Context, id string) (Onboarding, error) {
	var onboarding Onboarding

	err := get(ctx, a.client, a.baseURL+"/onboardings/"+url.PathEscape(id), &onboarding)

	return onboarding, err
}

// WaitFinal waits until an onboarding is over.
//
//   - ctx: the context for the operation. The wait ends with it.
//
// It returns the onboarding in its final state, or as last read when the wait gave up. It fails if
// it does not exist or is not over when the context ends.
func (a *OnboardingAPI) WaitFinal(ctx context.Context, id string) (Onboarding, error) {
	var last Onboarding

	err := poll(ctx, func(ctx context.Context) error {
		onboarding, err := a.Get(ctx, id)
		if err != nil {
			return err
		}

		last = onboarding
		if !onboarding.Final() {
			return fmt.Errorf("onboarding %s is still %s at %s", id, onboarding.Status, onboarding.CurrentStep)
		}

		return nil
	})

	var status *StatusError
	if errors.As(err, &status) && status.Status == http.StatusNotFound {
		return last, err
	}

	return last, err
}

// engineQuery is the query that picks the engine of an onboarding.
func engineQuery(engine string) string {
	if engine == "" {
		return ""
	}

	return "?" + url.Values{"engine": {engine}}.Encode()
}
