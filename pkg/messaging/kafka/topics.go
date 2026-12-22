package kafka

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// brokerDefault asks Kafka to use the value configured on the brokers.
const brokerDefault = -1

// EnsureTopics creates the topics that do not exist yet.
//
//   - The brokers do not create topics on demand, so a topic has to exist before the first publish
//     or subscribe.
//   - Topics that already exist are left untouched, including their partition count.
//   - The replication factor is the default of the brokers.
//   - topics: the topics that must exist.
func EnsureTopics(ctx context.Context, cluster Cluster, partitions int32, topics ...string) error {
	if len(cluster.Brokers) == 0 {
		return ErrNoBrokers
	}

	client, err := kgo.NewClient(cluster.connection()...)
	if err != nil {
		return fmt.Errorf("failed to create kafka admin client: %w", err)
	}
	defer client.Close()

	responses, err := kadm.NewClient(client).CreateTopics(ctx, partitions, brokerDefault, nil, topics...)
	if err != nil {
		return fmt.Errorf("failed to create kafka topics: %w", err)
	}

	for _, response := range responses.Sorted() {
		if response.Err != nil && !errors.Is(response.Err, kerr.TopicAlreadyExists) {
			return fmt.Errorf("failed to create kafka topic %s: %w", response.Topic, response.Err)
		}
	}

	return nil
}

// ensureRetryInterval is how long EnsureTopicsWithin waits before asking the brokers again.
const ensureRetryInterval = time.Second

// EnsureTopicsWithin creates the topics that do not exist yet, waiting for the brokers to be reachable.
//
//   - Meant for the startup of a service, which may come up before Kafka is ready.
//   - Tries again every second until it works or the wait is over.
//   - Having no brokers is a configuration mistake, and is returned right away.
//   - topics: the topics that must exist.
//
// It returns the last error if the topics could not be ensured in time.
func EnsureTopicsWithin(ctx context.Context, cluster Cluster, partitions int32, wait time.Duration, topics ...string) error {
	ctx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()

	for {
		err := EnsureTopics(ctx, cluster, partitions, topics...)
		if err == nil || errors.Is(err, ErrNoBrokers) {
			return err
		}

		select {
		case <-ctx.Done():
			return err
		case <-time.After(ensureRetryInterval):
		}
	}
}
