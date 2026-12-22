package kafka

import (
	"crypto/tls"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Cluster is the Kafka every client of the package talks to, from the configuration of the service.
type Cluster struct {
	// The bootstrap brokers.
	Brokers []string
	// Whether the connections use TLS, for a managed Kafka that only takes encrypted clients, such as
	// Amazon MSK. The Compose broker is plaintext.
	TLS bool
}

// connection is how a client reaches the cluster: the seed brokers and, with TLS on, TLS 1.2 or
// later with the system roots.
func (c Cluster) connection() []kgo.Opt {
	opts := []kgo.Opt{kgo.SeedBrokers(c.Brokers...)}

	if c.TLS {
		opts = append(opts, kgo.DialTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12}))
	}

	return opts
}
