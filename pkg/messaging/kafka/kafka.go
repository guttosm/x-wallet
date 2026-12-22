// Package kafka implements the messaging contracts on top of Apache Kafka.
package kafka

import (
	"errors"

	"github.com/guttosm/x-wallet/pkg/messaging"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Errors returned when a publisher or a subscriber is created with missing settings.
var (
	ErrNoBrokers = errors.New("kafka: at least one broker is required")
	ErrNoGroup   = errors.New("kafka: the consumer group is required")
	ErrNoTopics  = errors.New("kafka: at least one topic is required")
)

// toRecord converts a message into the Kafka record that is produced.
func toRecord(message messaging.Message) *kgo.Record {
	record := &kgo.Record{
		Topic: message.Topic,
		Value: message.Value,
	}

	// A nil key lets Kafka spread the records, while an empty one would pin them to a partition
	if message.Key != "" {
		record.Key = []byte(message.Key)
	}

	for key, value := range message.Headers {
		record.Headers = append(record.Headers, kgo.RecordHeader{Key: key, Value: []byte(value)})
	}

	return record
}

// toMessage converts a consumed Kafka record into a message.
func toMessage(record *kgo.Record) messaging.Message {
	message := messaging.Message{
		Topic: record.Topic,
		Key:   string(record.Key),
		Value: record.Value,
	}

	if len(record.Headers) > 0 {
		message.Headers = make(map[string]string, len(record.Headers))
		for _, header := range record.Headers {
			message.Headers[header.Key] = string(header.Value)
		}
	}

	return message
}
