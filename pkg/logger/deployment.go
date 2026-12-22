package logger

import (
	"net/url"
	"os"
	"strings"
)

// envResourceAttributes is the OpenTelemetry variable that describes a deployment. The spans and the
// metrics read it too, so a log line and its trace name the same environment and version.
const envResourceAttributes = "OTEL_RESOURCE_ATTRIBUTES"

// The deployment of a service whose environment does not describe one.
const (
	defaultEnv     = "local"
	defaultVersion = "dev"
)

// Deployment is which build of a service runs, and where.
type Deployment struct {
	// The environment, e.g. production.
	Env string
	// The version of the build.
	Version string
}

// ParseDeployment reads the deployment from the value of OTEL_RESOURCE_ATTRIBUTES.
//
//   - Reads deployment.environment and service.version. One that is missing or blank is "local" and
//     "dev".
//   - attributes: pairs such as "deployment.environment=production,service.version=1.4.0", with the
//     values percent-encoded, as OpenTelemetry defines them.
func ParseDeployment(attributes string) Deployment {
	deployment := Deployment{Env: defaultEnv, Version: defaultVersion}

	for pair := range strings.SplitSeq(attributes, ",") {
		name, value, _ := strings.Cut(pair, "=")

		value = strings.TrimSpace(value)
		if decoded, err := url.PathUnescape(value); err == nil {
			value = decoded
		}

		if value == "" {
			continue
		}

		switch strings.TrimSpace(name) {
		case "deployment.environment":
			deployment.Env = value
		case "service.version":
			deployment.Version = value
		}
	}

	return deployment
}

// deploymentFromEnv reads the deployment of this process.
func deploymentFromEnv() Deployment {
	return ParseDeployment(os.Getenv(envResourceAttributes))
}
