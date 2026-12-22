// Package stack drives the docker-compose stack of the repository from a test.
//
// It is what the suites under tests/ share: it starts the services with the settings a suite
// needs, seeds the demo accounts, stops and starts containers, talks to the transfer and ledger
// APIs, reads the logs, and checks that the books of the ledger are sound. Nothing in it depends
// on the testing package: every function returns an error, and the caller decides what it means.
//
// Every wait is a poll that ends with the context, so the context a caller passes must carry the
// deadline.
package stack

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

const (
	// composeFile is the file that marks the root of the repository.
	composeFile = "docker-compose.yml"

	// pollInterval is how often a wait looks again.
	pollInterval = 200 * time.Millisecond

	// requestTimeout is how long one HTTP request may take.
	requestTimeout = 10 * time.Second
)

// Service is the name of a service in docker-compose.yml.
type Service string

// The services of the stack a test can act on.
const (
	TransferService     Service = "transfer-service"
	FraudService        Service = "fraud-service"
	LedgerService       Service = "ledger-service"
	OnboardingService   Service = "onboarding-service"
	KYCService          Service = "kyc-service"
	IdentityService     Service = "identity-service"
	WalletService       Service = "wallet-service"
	NotificationService Service = "notification-service"
	Kafka               Service = "kafka"
)

// serviceURLs is where each service listens on the host, as docker-compose.yml publishes it.
var serviceURLs = map[Service]string{
	TransferService:     "http://127.0.0.1:8081",
	FraudService:        "http://127.0.0.1:8082",
	LedgerService:       "http://127.0.0.1:8083",
	OnboardingService:   "http://127.0.0.1:8084",
	KYCService:          "http://127.0.0.1:8085",
	IdentityService:     "http://127.0.0.1:8086",
	WalletService:       "http://127.0.0.1:8087",
	NotificationService: "http://127.0.0.1:8088",
}

// applications are the services built from this repository, in the order they are named to Compose.
var applications = []Service{
	TransferService, FraudService, LedgerService, OnboardingService, KYCService, IdentityService, WalletService, NotificationService,
}

// publishers are the services that publish through an outbox, whose outbox must be empty at rest.
var publishers = []Service{TransferService, FraudService, LedgerService, OnboardingService, KYCService, IdentityService, WalletService}

// Stack is the docker-compose stack of the repository, seen from the host.
type Stack struct {
	// The API of the transfer-service.
	Transfers *TransferAPI
	// The API of the ledger-service.
	Ledger      *LedgerAPI
	Onboardings *OnboardingAPI

	tokens *tokens

	// The root of the repository, where docker-compose.yml is.
	dir string
	// How Compose is called on this machine: "docker compose" or "docker-compose".
	command []string
	// When the stack was looked up. SoundBooks reads the ledger logs from then on.
	created time.Time
}

// New finds the stack of the repository the test runs in.
//
//   - The root of the repository is the closest directory, from the working directory up, that
//     holds docker-compose.yml. Go runs a test in the directory of its package, so this works from
//     any package of the repository.
//   - Compose is the "docker compose" plugin when it is installed, and the standalone
//     docker-compose otherwise, as in the Makefile.
//   - Nothing is started: call Up for that.
//
// It fails if docker-compose.yml or Compose cannot be found.
func New(ctx context.Context) (*Stack, error) {
	dir, err := findRoot()
	if err != nil {
		return nil, err
	}

	command, err := composeCommand(ctx)
	if err != nil {
		return nil, err
	}

	tokens := &tokens{client: &http.Client{Timeout: requestTimeout}}
	client := &http.Client{Timeout: requestTimeout, Transport: &bearer{base: http.DefaultTransport, tokens: tokens}}

	return &Stack{
		tokens:      tokens,
		Transfers:   &TransferAPI{client: client, baseURL: serviceURLs[TransferService]},
		Ledger:      &LedgerAPI{client: client, baseURL: serviceURLs[LedgerService]},
		Onboardings: &OnboardingAPI{client: client, baseURL: serviceURLs[OnboardingService]},
		dir:         dir,
		command:     command,
		created:     time.Now(),
	}, nil
}

// Up starts the services, PostgreSQL and Kafka, and waits until the services are ready.
//
//   - Runs "up -d" for the eight services, which brings PostgreSQL and Kafka with them. Images that
//     do not exist are built; images that exist are used as they are.
//   - Compose only recreates a container whose settings changed, and keeps the data volumes. A
//     second call with other settings is how a suite changes them, and a call with nil puts the
//     defaults back. A container that is recreated loses its logs.
//   - Waits as WaitReady does.
//   - ctx: the context for the operation. Its deadline covers the start and the wait.
//   - env: settings that docker-compose.yml reads from the shell, such as
//     FRAUD_VELOCITY_MAX_TRANSFERS. Nil for the defaults.
//
// It fails if Compose fails or a service is not ready when the context ends.
func (s *Stack) Up(ctx context.Context, env map[string]string) error {
	args := []string{"up", "-d"}
	for _, service := range applications {
		args = append(args, string(service))
	}

	// The APIs check tokens of Keycloak
	args = append(args, "keycloak")

	if _, err := s.compose(ctx, env, args...); err != nil {
		return err
	}

	if err := s.WaitReady(ctx); err != nil {
		return err
	}

	// The APIs need a token of Keycloak, which may start after them
	return s.waitForTokens(ctx)
}

// Seed opens the demo accounts and deposits their initial balances.
//
// Runs the seed command of the ledger-service in a container of its own. It is safe to run again:
// the second run changes nothing.
func (s *Stack) Seed(ctx context.Context) error {
	_, err := s.compose(ctx, nil, "run", "--rm", "-T", string(LedgerService), "seed")

	return err
}

// WaitReady waits until services answer their readiness probe.
//
//   - A service is ready when GET /readyz answers 200, which it does once it reaches its database
//     and Kafka. PostgreSQL and Kafka have no probe of their own: wait for the services instead.
//   - ctx: the context for the operation. The wait ends with it.
//   - services: the services to wait for. None means the eight services of the repository.
//
// The error names what is not ready when the context ends, or a service that has no probe.
func (s *Stack) WaitReady(ctx context.Context, services ...Service) error {
	if len(services) == 0 {
		services = applications
	}

	for _, service := range services {
		if _, known := serviceURLs[service]; !known {
			return fmt.Errorf("%s has no readiness probe", service)
		}
	}

	client := &http.Client{Timeout: requestTimeout}

	return poll(ctx, func(ctx context.Context) error {
		for _, service := range services {
			if err := probe(ctx, client, serviceURLs[service]+"/readyz"); err != nil {
				return fmt.Errorf("%s is not ready: %w", service, err)
			}
		}

		return nil
	})
}

// Stop stops the container of a service and waits for it to exit, as "docker compose stop" does.
func (s *Stack) Stop(ctx context.Context, service Service) error {
	_, err := s.compose(ctx, nil, "stop", string(service))

	return err
}

// Start starts the container of a service that was stopped or killed.
//
// Returns once the container runs, not once the service is ready: call WaitReady for that.
func (s *Stack) Start(ctx context.Context, service Service) error {
	_, err := s.compose(ctx, nil, "start", string(service))

	return err
}

// Kill ends the container of a service at once, with SIGKILL: the service has no chance to
// finish what it was doing.
//
// Docker does not restart a container that was killed by hand, whatever its restart policy: call
// Start.
func (s *Stack) Kill(ctx context.Context, service Service) error {
	_, err := s.compose(ctx, nil, "kill", string(service))

	return err
}

// Pause freezes the container of a service: its processes stop running and its connections stay
// open, which is what an unresponsive service looks like from the outside.
func (s *Stack) Pause(ctx context.Context, service Service) error {
	_, err := s.compose(ctx, nil, "pause", string(service))

	return err
}

// Unpause lets the container of a paused service run again.
func (s *Stack) Unpause(ctx context.Context, service Service) error {
	_, err := s.compose(ctx, nil, "unpause", string(service))

	return err
}

// Logs returns what a service logged.
//
//   - The lines are the ones of the container the service runs in now, without the prefix and the
//     colours Compose adds: one JSON record per line for the services of the repository. The logs
//     of a container that was recreated are gone.
//   - since: only lines logged from this moment on are returned. The zero time returns every line.
func (s *Stack) Logs(ctx context.Context, service Service, since time.Time) (string, error) {
	args := []string{"logs", "--no-color", "--no-log-prefix"}
	if !since.IsZero() {
		args = append(args, "--since", since.UTC().Format(time.RFC3339))
	}

	return s.compose(ctx, nil, append(args, string(service))...)
}

// compose runs one Compose command at the root of the repository and returns what it printed.
func (s *Stack) compose(ctx context.Context, env map[string]string, args ...string) (string, error) {
	var stdout, stderr bytes.Buffer

	//nolint:gosec // G204: the program is docker or docker-compose, and the arguments are the subcommands of this file
	cmd := exec.CommandContext(ctx, s.command[0], slices.Concat(s.command[1:], args)...)
	cmd.Dir = s.dir
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	// The last value of a variable wins, so the settings of the caller override the shell
	cmd.Env = os.Environ()
	for name, value := range env {
		cmd.Env = append(cmd.Env, name+"="+value)
	}

	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("%s %s failed: %w: %s",
			strings.Join(s.command, " "), strings.Join(args, " "), err, strings.TrimSpace(stderr.String()))
	}

	return stdout.String(), nil
}

// findRoot returns the closest directory, from the working directory up, that holds docker-compose.yml.
func findRoot() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", fmt.Errorf("failed to read the working directory: %w", err)
	}

	for {
		if _, err := os.Stat(filepath.Join(dir, composeFile)); err == nil {
			return dir, nil
		}

		parent := filepath.Dir(dir)
		if parent == dir {
			return "", fmt.Errorf("no %s in the working directory or above it", composeFile)
		}

		dir = parent
	}
}

// composeCommand returns how Compose is called on this machine.
func composeCommand(ctx context.Context) ([]string, error) {
	if exec.CommandContext(ctx, "docker", "compose", "version").Run() == nil {
		return []string{"docker", "compose"}, nil
	}

	if _, err := exec.LookPath("docker-compose"); err == nil {
		return []string{"docker-compose"}, nil
	}

	return nil, errors.New("neither the docker compose plugin nor docker-compose is installed")
}

// probe reads a URL and fails unless the answer is 200.
func probe(ctx context.Context, client *http.Client, url string) error {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}

	_, err = do(client, request, http.StatusOK, nil)

	return err
}

// poll calls check until it succeeds or the context ends, and then returns its last error.
func poll(ctx context.Context, check func(ctx context.Context) error) error {
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	for {
		err := check(ctx)
		if err == nil {
			return nil
		}

		select {
		case <-ctx.Done():
			return fmt.Errorf("%w (gave up: %w)", err, ctx.Err())
		case <-ticker.C:
		}
	}
}
