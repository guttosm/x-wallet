package middleware

// Code names an error for a program: the client branches on it, and a query of the logs counts it.
// Codes are stable. A message can be reworded; a code cannot be renamed.
type Code string

// The codes of the APIs.
const (
	// The request.
	CodeInvalidRequest    Code = "invalid_request"
	CodeInvalidTransfer   Code = "invalid_transfer"
	CodeInvalidOnboarding Code = "invalid_onboarding"
	CodeInvalidChange     Code = "invalid_change"
	CodeInvalidCursor     Code = "invalid_cursor"
	CodeBodyTooLarge      Code = "body_too_large"
	CodeBodyUnreadable    Code = "body_unreadable"

	// The caller.
	CodeAuthenticationRequired Code = "authentication_required"
	CodeInvalidToken           Code = "invalid_token"
	CodeRoleRequired           Code = "role_required"
	CodeAccountNotOwned        Code = "account_not_owned"

	// What was asked for.
	CodeRouteNotFound      Code = "route_not_found"
	CodeTransferNotFound   Code = "transfer_not_found"
	CodeAccountNotFound    Code = "account_not_found"
	CodeOnboardingNotFound Code = "onboarding_not_found"
	CodeWalletNotFound     Code = "wallet_not_found"
	CodeInvalidState       Code = "invalid_state"

	// The Idempotency-Key.
	CodeIdempotencyKeyRequired Code = "idempotency_key_required"
	CodeIdempotencyKeyInvalid  Code = "idempotency_key_invalid"
	CodeIdempotencyKeyReused   Code = "idempotency_key_reused"
	CodeIdempotencyInProgress  Code = "idempotency_in_progress"

	// The service.
	CodeEngineUnavailable Code = "engine_unavailable"
	CodeNotReady          Code = "not_ready"
	CodeInternalError     Code = "internal_error"
)
