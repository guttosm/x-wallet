package testutil

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	// kafkaImage is the same image the docker-compose stack runs.
	kafkaImage = "apache/kafka:4.4.0"

	kafkaPort          = "9094/tcp"
	kafkaStarterScript = "/tmp/testcontainers_start.sh"

	// kafkaTopicTimeout is how long a topic that was just created may take to reach the brokers.
	kafkaTopicTimeout = 60 * time.Second
)

// The Kafka container of a test binary. Unlike the PostgreSQL one it is not shared by the binaries
// of a run: the broker advertises the port Docker mapped for it, which only the binary that
// started it knows. Tests keep apart with a topic and a consumer group of their own.
var (
	kafkaOnce    sync.Once
	kafkaBrokers []string
	errKafka     error
)

// KafkaBrokers returns the brokers of the Kafka container of the test binary.
//
//   - Skips the test in short mode, since it needs Docker.
//   - One broker serves every test of the binary. It starts with the first test that needs it, and
//     Testcontainers removes it once the run ends.
//   - Topics are not created on demand. The test creates the ones it uses, with unique names.
func KafkaBrokers(t *testing.T) []string {
	t.Helper()

	if testing.Short() {
		t.Skip("Skipping test that needs Docker in short mode")
	}

	kafkaOnce.Do(func() {
		errKafka = retryOnReaperRace(func() error {
			kafkaC, brokers, err := StartKafka(context.Background())
			if err != nil {
				_ = testcontainers.TerminateContainer(kafkaC)
				return err
			}

			kafkaBrokers = brokers

			return nil
		})
	})
	require.NoError(t, errKafka, "Failed to start Kafka container")

	return kafkaBrokers
}

// StartKafka starts a single-node KRaft broker configured like the one in docker-compose.yml.
//
//   - The broker has to advertise the port Docker mapped on the host, which is only known once the
//     container is running. So the container starts by waiting for a script, and the script,
//     written after the port is known, sets the advertised listener and launches Kafka.
//   - Tests use KafkaBrokers. This is for a TestMain that manages the container itself.
//
// It returns the container, for the caller to terminate. Not nil when the start failed halfway.
func StartKafka(ctx context.Context) (testcontainers.Container, []string, error) {
	var brokers []string

	kafkaC, err := testcontainers.Run(ctx, kafkaImage,
		testcontainers.WithExposedPorts(kafkaPort),
		testcontainers.WithEnv(map[string]string{
			"KAFKA_NODE_ID":                                  "1",
			"KAFKA_PROCESS_ROLES":                            "broker,controller",
			"KAFKA_LISTENERS":                                "INTERNAL://:9092,EXTERNAL://:9094,CONTROLLER://:9093",
			"KAFKA_LISTENER_SECURITY_PROTOCOL_MAP":           "INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT",
			"KAFKA_INTER_BROKER_LISTENER_NAME":               "INTERNAL",
			"KAFKA_CONTROLLER_LISTENER_NAMES":                "CONTROLLER",
			"KAFKA_CONTROLLER_QUORUM_VOTERS":                 "1@localhost:9093",
			"KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR":         "1",
			"KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1",
			"KAFKA_TRANSACTION_STATE_LOG_MIN_ISR":            "1",
			"KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS":         "0",
			"KAFKA_AUTO_CREATE_TOPICS_ENABLE":                "false",
		}),
		testcontainers.WithEntrypoint("sh"),
		testcontainers.WithCmd("-c", "while [ ! -f "+kafkaStarterScript+" ]; do sleep 0.1; done; sh "+kafkaStarterScript),
		testcontainers.WithLifecycleHooks(testcontainers.ContainerLifecycleHooks{
			PostStarts: []testcontainers.ContainerHook{
				func(ctx context.Context, c testcontainers.Container) error {
					if err := wait.ForMappedPort(kafkaPort).WaitUntilReady(ctx, c); err != nil {
						return fmt.Errorf("wait for mapped port: %w", err)
					}

					endpoint, err := c.PortEndpoint(ctx, kafkaPort, "")
					if err != nil {
						return fmt.Errorf("port endpoint: %w", err)
					}
					brokers = []string{endpoint}

					script := fmt.Sprintf("export KAFKA_ADVERTISED_LISTENERS=INTERNAL://localhost:9092,EXTERNAL://%s\nexec /etc/kafka/docker/run\n", endpoint)
					if err := c.CopyToContainer(ctx, []byte(script), kafkaStarterScript, 0o755); err != nil {
						return fmt.Errorf("copy starter script: %w", err)
					}

					return wait.ForLog("Kafka Server started").WithStartupTimeout(2*time.Minute).WaitUntilReady(ctx, c)
				},
			},
		}),
	)

	return kafkaC, brokers, err
}

// WaitForKafkaTopics waits until the brokers serve every partition of the topics.
//
//   - A topic that was just created takes a moment to reach the brokers, longer when many tests
//     create topics at the same time. A publish that comes before it fails, as if the topic did not
//     exist.
//   - Fails the test if the topics are not served within a minute.
func WaitForKafkaTopics(t *testing.T, brokers []string, topics ...string) {
	t.Helper()

	// The short age makes every check ask the brokers, instead of using the answer of the last one
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.MetadataMinAge(10*time.Millisecond))
	require.NoError(t, err, "Failed to create admin client")
	defer client.Close()

	admin := kadm.NewClient(client)

	require.Eventually(t, func() bool {
		// The end offsets are answered by the leader of each partition, once it has the partition
		offsets, err := admin.ListEndOffsets(t.Context(), topics...)

		return err == nil && len(offsets) == len(topics) && offsets.Error() == nil
	}, kafkaTopicTimeout, 50*time.Millisecond, "Topics %v did not reach the brokers", topics)
}
