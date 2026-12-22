package logger

// The names of the fields of a log record. A field that several services write is named here, so a
// query works on the lines of all of them.
//
// A line never has both a field and another one that starts with its name and a dot, such as `error`
// and `error.kind`: log stores turn the dots into nested objects, and the two would collide.
const (
	// The standard fields. New adds the first three to every line, and the context gives the others.
	ServiceKey       = "service"
	EnvKey           = "env"
	VersionKey       = "version"
	TraceIDKey       = "trace_id"
	SpanIDKey        = "span_id"
	CorrelationIDKey = "correlation_id"
	SagaIDKey        = "saga_id"

	// DatadogTraceIDKey and DatadogSpanIDKey are the fields Datadog reads to link a log to its
	// trace. They hold the same ids as trace_id and span_id, in the form Datadog expects.
	DatadogTraceIDKey = "dd.trace_id"
	DatadogSpanIDKey  = "dd.span_id"

	// The request line.
	HTTPMethodKey             = "http.method"
	HTTPRouteKey              = "http.route"
	HTTPStatusCodeKey         = "http.status_code"
	HTTPRequestContentTypeKey = "http.request.content_type"
	HTTPRequestBodyBytesKey   = "http.request.body_bytes"
	HTTPRequestFieldsKey      = "http.request.fields"
	HTTPRequestQueryKeysKey   = "http.request.query_keys"
	UserIDKey                 = "usr.id"
	ClientIDKey               = "client.id"

	// DurationKey is how long the work of the line took, in nanoseconds.
	DurationKey = "duration"

	// Why something failed. ErrorMessageKey only holds a text written by the service, with no value
	// of a request; the text of a Go error goes in ErrorCauseKey.
	ErrorCodeKey    = "error.code"
	ErrorKindKey    = "error.kind"
	ErrorMessageKey = "error.message"
	ErrorCauseKey   = "error.cause"

	// The decision line.
	EventNameKey    = "evt.name"
	EventOutcomeKey = "evt.outcome"
	EventReasonKey  = "evt.reason"
	CurrencyKey     = "currency"
	AmountBandKey   = "amount_band"

	// The dependency failure line.
	DependencyNameKey      = "dependency.name"
	DependencyOperationKey = "dependency.operation"

	// The lines of the messages.
	MessagingTopicKey         = "messaging.topic"
	MessagingPartitionKey     = "messaging.partition"
	MessagingOffsetKey        = "messaging.offset"
	MessagingConsumerGroupKey = "messaging.consumer_group"
	EventIDKey                = "event_id"
	EventTypeKey              = "event_type"
	AttemptKey                = "attempt"
	OutcomeKey                = "outcome"

	// The internal ids of what a line is about.
	TransferIDKey   = "transfer_id"
	OnboardingIDKey = "onboarding_id"
	WalletIDKey     = "wallet_id"
)
