package service

import (
	identityv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/identity/v1"
	kycv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/kyc/v1"
	walletv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/wallet/v1"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/services/onboarding-service/internal/temporal"
)

// answerOf turns an answer of a step into the signal of the Temporal workflow: its type, the ids a
// success carries and the reason of a failure. A type no step waits for is passed on as it is:
// the workflow ignores it, as the saga engine does.
func answerOf(envelope *events.Envelope) temporal.Answer {
	answer := temporal.Answer{EventID: envelope.EventID, Type: envelope.Type}

	switch envelope.Type {
	case events.TypeOf(&identityv1.IdentityProvisioned{}):
		var provisioned identityv1.IdentityProvisioned
		if envelope.DecodePayload(&provisioned) == nil {
			answer.UserID = provisioned.GetUserId()
		}
	case events.TypeOf(&walletv1.WalletCreated{}):
		var created walletv1.WalletCreated
		if envelope.DecodePayload(&created) == nil {
			answer.WalletID, answer.AccountID = created.GetWalletId(), created.GetAccountId()
		}
	case events.TypeOf(&kycv1.CustomerRejected{}):
		answer.Reason = reason(&kycv1.CustomerRejected{})(envelope)
	case events.TypeOf(&identityv1.IdentityProvisionFailed{}):
		answer.Reason = reason(&identityv1.IdentityProvisionFailed{})(envelope)
	case events.TypeOf(&walletv1.WalletCreationFailed{}):
		answer.Reason = reason(&walletv1.WalletCreationFailed{})(envelope)
	}

	return answer
}
