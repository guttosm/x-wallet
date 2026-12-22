package bootstrap

import "time"

// The values every service starts with. They are not settings: nothing in the environment
// changes them, and the services must agree on them.
const (
	// TopicPartitions is the partition count of the topics a service creates. Events are keyed
	// by their aggregate, so the partitions spread the aggregates over consumers while keeping
	// the events of each one in order. It is also the most replicas of a service that can share the
	// work. A topic that exists already keeps the partitions it has.
	TopicPartitions int32 = 6

	// BrokerWait is how long a service waits for Kafka at startup before giving up.
	BrokerWait = 30 * time.Second

	// ConsumerRestartDelay is how long a consumer waits before starting again after a failure.
	ConsumerRestartDelay = 2 * time.Second
)
