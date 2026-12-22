package httpapi_test

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/health"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/entity"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/httpapi"
	"github.com/guttosm/x-wallet/services/transfer-service/internal/service"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// steppingService returns the transfer in the state it was last moved to.
type steppingService struct {
	mu       sync.Mutex
	transfer entity.Transfer
}

func (s *steppingService) Request(context.Context, pgx.Tx, service.RequestTransfer) (*entity.Transfer, error) {
	return nil, nil
}

func (s *steppingService) ApplyEvent(context.Context, pgx.Tx, *events.Envelope) error { return nil }

func (s *steppingService) Get(_ context.Context, id string) (*entity.Transfer, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if id != s.transfer.ID {
		return nil, service.ErrTransferNotFound
	}

	transfer := s.transfer

	return &transfer, nil
}

func (s *steppingService) move(status entity.TransferStatus) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.transfer.Status = status
	s.transfer.Version++
}

// updates wakes the streams by hand.
type updates struct {
	mu      sync.Mutex
	streams []chan struct{}
}

func (u *updates) Subscribe(string) (<-chan struct{}, func()) {
	u.mu.Lock()
	defer u.mu.Unlock()

	changes := make(chan struct{}, 1)
	u.streams = append(u.streams, changes)

	return changes, func() {}
}

func (u *updates) wake() {
	u.mu.Lock()
	defer u.mu.Unlock()

	for _, changes := range u.streams {
		select {
		case changes <- struct{}{}:
		default:
		}
	}
}

func (u *updates) subscribers() int {
	u.mu.Lock()
	defer u.mu.Unlock()

	return len(u.streams)
}

type sse struct {
	event string
	id    string
	data  string
}

// readEvents reads the events of a stream until it ends.
func readEvents(t *testing.T, body *bufio.Scanner, into chan<- sse) {
	t.Helper()

	defer close(into)

	var current sse

	for body.Scan() {
		line := body.Text()

		switch {
		case line == "":
			if current.event != "" {
				into <- current
			}

			current = sse{}
		case strings.HasPrefix(line, "event: "):
			current.event = strings.TrimPrefix(line, "event: ")
		case strings.HasPrefix(line, "id: "):
			current.id = strings.TrimPrefix(line, "id: ")
		case strings.HasPrefix(line, "data: "):
			current.data = strings.TrimPrefix(line, "data: ")
		}
	}
}

func next(t *testing.T, received <-chan sse) (sse, bool) {
	t.Helper()

	select {
	case event, ok := <-received:
		return event, ok
	case <-time.After(3 * time.Second):
		t.Fatal("No event in time")
		return sse{}, false
	}
}

// The stream sends the transfer, then each change, and ends with the final state.
func TestStreamTransfer_FollowsTheTransferToItsEnd(t *testing.T) {
	t.Parallel()

	svc := &steppingService{transfer: entity.Transfer{
		ID: "t-1", SourceAccountID: "acc-001", DestinationAccountID: "acc-002",
		Amount: 1500, Currency: "BRL", Status: entity.TransferRequested, Version: 1,
	}}
	wakes := &updates{}

	server := httptest.NewServer(httpapi.NewRouter(health.NewHandler(), httpapi.NewHandler(svc).WithUpdates(wakes), nil))
	t.Cleanup(server.Close)

	response, err := http.Get(server.URL + "/transfers/t-1/events") //nolint:noctx // The test ends the stream by reading it to its end
	require.NoError(t, err)

	defer func() { _ = response.Body.Close() }()

	require.Equal(t, http.StatusOK, response.StatusCode)
	assert.Equal(t, "text/event-stream", response.Header.Get("Content-Type"))

	received := make(chan sse)

	go readEvents(t, bufio.NewScanner(response.Body), received)

	statusOf := func(event sse) string {
		var body struct {
			Status string `json:"status"`
		}

		require.NoError(t, json.Unmarshal([]byte(event.data), &body))

		return body.Status
	}

	first, _ := next(t, received)
	assert.Equal(t, "transfer", first.event)
	assert.Equal(t, "1", first.id, "The id of an event is the version of the transfer")
	assert.Equal(t, "REQUESTED", statusOf(first))

	require.Eventually(t, func() bool { return wakes.subscribers() == 1 }, time.Second, 10*time.Millisecond)

	// A wake with no change sends nothing; the next change is sent
	wakes.wake()
	svc.move(entity.TransferFraudApproved)
	wakes.wake()

	second, _ := next(t, received)
	assert.Equal(t, "FRAUD_APPROVED", statusOf(second))
	assert.Equal(t, "2", second.id)

	svc.move(entity.TransferDebited)
	svc.move(entity.TransferCompleted)
	wakes.wake()

	last, _ := next(t, received)
	assert.Equal(t, "COMPLETED", statusOf(last), "Changes that came together are sent as the latest state")

	_, open := next(t, received)
	assert.False(t, open, "The stream ends after a final state")
}

func TestStreamTransfer_FinalOrUnknown(t *testing.T) {
	t.Parallel()

	svc := &steppingService{transfer: entity.Transfer{
		ID: "t-1", SourceAccountID: "acc-001", DestinationAccountID: "acc-002", Status: entity.TransferRejected, Version: 2,
	}}

	router := httpapi.NewRouter(health.NewHandler(), httpapi.NewHandler(svc).WithUpdates(&updates{}), nil)

	t.Run("a transfer already final is sent once and the stream ends", func(t *testing.T) {
		t.Parallel()

		recorder := httptest.NewRecorder()
		router.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/transfers/t-1/events", nil))

		assert.Equal(t, http.StatusOK, recorder.Code)
		assert.Equal(t, 1, strings.Count(recorder.Body.String(), "event: transfer\n"))
		assert.Contains(t, recorder.Body.String(), `"status":"REJECTED"`)
	})

	t.Run("an unknown transfer is 404", func(t *testing.T) {
		t.Parallel()

		recorder := httptest.NewRecorder()
		router.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/transfers/nope/events", nil))

		assert.Equal(t, http.StatusNotFound, recorder.Code)
	})
}
