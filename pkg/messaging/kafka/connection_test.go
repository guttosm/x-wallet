package kafka

import (
	"crypto/tls"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestCluster_TLSIsOptIn(t *testing.T) {
	t.Parallel()

	for name, tlsOn := range map[string]bool{"plaintext": false, "TLS": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			client, err := kgo.NewClient(Cluster{Brokers: []string{"localhost:9092"}, TLS: tlsOn}.connection()...)
			require.NoError(t, err)
			t.Cleanup(client.Close)

			assert.Equal(t, []string{"localhost:9092"}, client.OptValue(kgo.SeedBrokers))

			config, _ := client.OptValue(kgo.DialTLSConfig).(*tls.Config)
			if !tlsOn {
				assert.Nil(t, config)
				return
			}

			require.NotNil(t, config)
			assert.EqualValues(t, tls.VersionTLS12, config.MinVersion)
		})
	}
}
