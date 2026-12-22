package messaging

// DeadLetterSuffix is appended to the name of a topic to get the topic of its dead letters.
const DeadLetterSuffix = ".dlq"

// Headers added to a message when it is sent to a dead-letter topic. The original headers,
// key and body are kept as they were.
const (
	// HeaderDeadLetterTopic is the topic the message was consumed from.
	HeaderDeadLetterTopic = "dlq_original_topic"

	// HeaderDeadLetterError is the message of the error that made the handler give up.
	HeaderDeadLetterError = "dlq_error"

	// HeaderDeadLetterReason is why the message was given up on: one of the DeadLetterReason values.
	HeaderDeadLetterReason = "dlq_reason"

	// HeaderDeadLetterAttempts is how many times the handler ran for the message.
	HeaderDeadLetterAttempts = "dlq_attempts"

	// HeaderDeadLetterFailedAt is when the message was dead-lettered, in RFC 3339 and UTC.
	HeaderDeadLetterFailedAt = "dlq_failed_at"
)

// Values of the HeaderDeadLetterReason header.
const (
	// DeadLetterReasonPermanent means the error can never be fixed by trying again.
	DeadLetterReasonPermanent = "permanent"

	// DeadLetterReasonRetriesExhausted means the error looked temporary, but kept happening.
	DeadLetterReasonRetriesExhausted = "retries_exhausted"
)

// DeadLetterTopic returns the topic that receives the messages of a topic that could not be handled.
func DeadLetterTopic(topic string) string {
	return topic + DeadLetterSuffix
}

// WithDeadLetterTopics returns the topics a service reads together with the dead-letter topic of each.
//
// It returns the topics, in the order given, followed by their dead-letter topics in the same
// order.
func WithDeadLetterTopics(topics ...string) []string {
	all := make([]string, 0, 2*len(topics))
	all = append(all, topics...)

	for _, topic := range topics {
		all = append(all, DeadLetterTopic(topic))
	}

	return all
}
