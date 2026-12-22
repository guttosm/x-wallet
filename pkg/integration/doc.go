// Package integration holds the tests that run the messaging packages together against real
// PostgreSQL and Kafka: the outbox relay, the broker, the retry policy and the inbox, wired the
// way the services wire them. It has no code of its own.
package integration
