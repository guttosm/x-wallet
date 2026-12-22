package events

// Headers that travel with every event message, next to the envelope in the body.
// They let a consumer or an operator identify the event without parsing it.
const (
	HeaderEventID   = "event_id"
	HeaderEventType = "event_type"

	// HeaderCorrelationID carries the correlation_id of the request that started the saga, so a
	// consumer can log it before it parses the body. The W3C traceparent travels next to it.
	HeaderCorrelationID = "correlation_id"
)

// Topic returns the name of the topic that carries the events of an aggregate type.
func Topic(aggregateType string) string {
	return "wallet." + aggregateType + ".events"
}

// The kinds of aggregate whose events are published, and so the names of the topics they use,
// through Topic. Events of the transfer saga all use the transfer as their aggregate, whoever
// publishes them: their aggregate_id, and so their message key, is the transfer_id, which keeps
// the events of one transfer in order within each topic.
const (
	// AggregateTransfer is the aggregate of the events of the transfer-service.
	AggregateTransfer = "transfer"

	// AggregateFraud is the aggregate of the events of the fraud-service.
	AggregateFraud = "fraud"

	// AggregateLedger is the aggregate of the events of the ledger-service.
	AggregateLedger = "ledger"

	// The topics of the onboarding saga (ADR-0011). Their messages use the onboarding as their
	// aggregate, whoever publishes them, so the steps of one onboarding stay in order.

	// AggregateOnboarding carries the commands of the onboarding-service and its final events.
	AggregateOnboarding = "onboarding"

	// AggregateKYC carries the answers of the kyc-service.
	AggregateKYC = "kyc"

	// AggregateIdentity carries the answers of the identity-service.
	AggregateIdentity = "identity"

	// AggregateWallet carries the events of the wallet-service.
	AggregateWallet = "wallet"
)
