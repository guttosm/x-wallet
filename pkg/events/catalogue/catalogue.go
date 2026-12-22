// Package catalogue says which service publishes each event and which ones consume it,
// and renders it as an AsyncAPI document and as the catalogue table of docs/events.md. The
// schemas come from the Protobuf contracts, and the test of the package fails when an event of
// the contracts is missing here, or when the documents are not the ones this package renders.
package catalogue

import (
	"fmt"
	"slices"
	"strings"

	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	// The contracts, registered so their schemas can be read
	_ "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/fraud/v1"
	_ "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/identity/v1"
	_ "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/kyc/v1"
	_ "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/ledger/v1"
	_ "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/onboarding/v1"
	_ "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/transfer/v1"
	_ "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/wallet/v1"
)

// Consumer is a consumer group and the events of a topic it acts on. A group reads every event of
// its topics and skips the others.
type Consumer struct {
	// The service.
	Service string
	// Its consumer group, the name of its inbox.
	Group string
	// The events it acts on.
	Events []string
}

// Topic is one topic: the service that publishes to it, what it carries and who reads it.
type Topic struct {
	// The topic, wallet.<aggregate>.events.
	Name string
	// The only service that publishes to it, through its outbox.
	Publisher string
	// What the message key is.
	Key string
	// The events it carries, in the order of the flow.
	Events []string
	// Who reads it.
	Consumers []Consumer
}

// Topics is the catalogue: every topic of the wallet, in the order of the two sagas.
var Topics = []Topic{
	{
		Name: "wallet.transfer.events", Publisher: "transfer-service", Key: "transfer_id",
		Events: []string{"TransferRequested", "TransferCompleted", "TransferReversed"},
		Consumers: []Consumer{
			{"fraud-service", "fraud-service.transfer-events", []string{"TransferRequested"}},
			{"ledger-service", "ledger-service.transfer-events", []string{"TransferRequested"}},
			{"notification-service", "notification-service.events", []string{"TransferCompleted", "TransferReversed"}},
		},
	},
	{
		Name: "wallet.fraud.events", Publisher: "fraud-service", Key: "transfer_id",
		Events: []string{"FraudApproved", "FraudRejected"},
		Consumers: []Consumer{
			{"transfer-service", "transfer-service.saga-events", []string{"FraudApproved", "FraudRejected"}},
			{"ledger-service", "ledger-service.saga-events", []string{"FraudApproved"}},
		},
	},
	{
		Name: "wallet.ledger.events", Publisher: "ledger-service", Key: "transfer_id",
		Events: []string{"AccountDebited", "InsufficientFunds", "AccountCredited", "CreditFailed", "DebitReversed"},
		Consumers: []Consumer{
			{"transfer-service", "transfer-service.saga-events", []string{"AccountDebited", "InsufficientFunds", "AccountCredited", "CreditFailed", "DebitReversed"}},
			{"ledger-service", "ledger-service.saga-events", []string{"AccountDebited", "CreditFailed"}},
		},
	},
	{
		Name: "wallet.onboarding.events", Publisher: "onboarding-service", Key: "onboarding_id",
		Events: []string{
			"VerifyCustomer", "ProvisionIdentity", "CreateWallet", "DeprovisionIdentity",
			"OnboardingCompleted", "OnboardingRejected", "OnboardingFailed",
		},
		Consumers: []Consumer{
			{"kyc-service", "kyc-service.onboarding-commands", []string{"VerifyCustomer"}},
			{"identity-service", "identity-service.events", []string{"ProvisionIdentity", "DeprovisionIdentity"}},
			{"wallet-service", "wallet-service.onboarding-commands", []string{"CreateWallet"}},
			{"notification-service", "notification-service.events", []string{"OnboardingCompleted"}},
		},
	},
	{
		Name: "wallet.kyc.events", Publisher: "kyc-service", Key: "onboarding_id",
		Events: []string{"CustomerVerified", "CustomerRejected"},
		Consumers: []Consumer{
			{"onboarding-service", "onboarding-service.step-events", []string{"CustomerVerified", "CustomerRejected"}},
		},
	},
	{
		Name: "wallet.identity.events", Publisher: "identity-service", Key: "onboarding_id",
		Events: []string{"IdentityProvisioned", "IdentityProvisionFailed", "IdentityDeprovisioned"},
		Consumers: []Consumer{
			{"onboarding-service", "onboarding-service.step-events", []string{"IdentityProvisioned", "IdentityProvisionFailed", "IdentityDeprovisioned"}},
		},
	},
	{
		Name: "wallet.wallet.events", Publisher: "wallet-service", Key: "onboarding_id for WalletCreated and WalletCreationFailed, wallet_id after",
		Events: []string{"WalletCreated", "WalletCreationFailed", "WalletBlocked", "WalletUnblocked"},
		Consumers: []Consumer{
			{"onboarding-service", "onboarding-service.step-events", []string{"WalletCreated", "WalletCreationFailed"}},
			{"ledger-service", "ledger-service.wallet-events", []string{"WalletCreated", "WalletBlocked", "WalletUnblocked"}},
			{"identity-service", "identity-service.events", []string{"WalletCreated"}},
		},
	},
}

// Event is an event of the contracts, with its schema.
type Event struct {
	// The major version, from the Protobuf package.
	Version int
	// The schema of its payload.
	Descriptor protoreflect.MessageDescriptor
}

// Events lists every event the contracts define, by name.
func Events() map[string]Event {
	found := map[string]Event{}

	protoregistry.GlobalTypes.RangeMessages(func(messageType protoreflect.MessageType) bool {
		descriptor := messageType.Descriptor()

		var version int
		if _, err := fmt.Sscanf(string(descriptor.ParentFile().Package().Name()), "v%d", &version); err != nil ||
			!strings.HasPrefix(string(descriptor.FullName()), "wallet.") {
			return true
		}

		found[string(descriptor.Name())] = Event{Version: version, Descriptor: descriptor}

		return true
	})

	return found
}

// Check reports what is wrong with the catalogue.
//
// It returns every event of the contracts on no topic, every event of a topic the contracts do not
// define, and every consumer acting on an event its topic does not carry. Empty when sound.
func Check() []string {
	var problems []string

	known, placed := Events(), map[string]bool{}

	for _, topic := range Topics {
		for _, event := range topic.Events {
			if _, ok := known[event]; !ok {
				problems = append(problems, fmt.Sprintf("%s carries %s, which no contract defines", topic.Name, event))
			}

			placed[event] = true
		}

		for _, consumer := range topic.Consumers {
			for _, event := range consumer.Events {
				if !slices.Contains(topic.Events, event) {
					problems = append(problems, fmt.Sprintf("%s acts on %s, which %s does not carry", consumer.Group, event, topic.Name))
				}
			}
		}
	}

	for name := range known {
		if !placed[name] {
			problems = append(problems, fmt.Sprintf("%s is defined by the contracts and on no topic", name))
		}
	}

	slices.Sort(problems)

	return problems
}

// consumersOf lists the services that act on an event.
func consumersOf(event string) []string {
	var services []string

	for _, topic := range Topics {
		for _, consumer := range topic.Consumers {
			if slices.Contains(consumer.Events, event) && !slices.Contains(services, consumer.Service) {
				services = append(services, consumer.Service)
			}
		}
	}

	return services
}
