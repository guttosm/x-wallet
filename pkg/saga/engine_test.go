package saga_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	identityv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/identity/v1"
	kycv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/kyc/v1"
	onboardingv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/onboarding/v1"
	walletv1 "github.com/guttosm/x-wallet/pkg/contracts/gen/wallet/wallet/v1"
	"github.com/guttosm/x-wallet/pkg/events"
	"github.com/guttosm/x-wallet/pkg/retry"
	"github.com/guttosm/x-wallet/pkg/saga"
	"github.com/guttosm/x-wallet/pkg/testutil"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// The migrations the onboarding-service applies, so the engine runs against the real schema.
var migrations = []string{
	"../../services/onboarding-service/migrations/00001_create_outbox.sql",
	"../../services/onboarding-service/migrations/00004_create_sagas.sql",
}

// definition is an onboarding: KYC, then an identity that can be undone, then a wallet, then a
// notification nobody answers.
func definition() saga.Definition {
	return saga.Definition{
		Type:          "onboarding",
		AggregateType: events.AggregateOnboarding,
		Timeout:       time.Minute,
		MaxAttempts:   2,
		Steps: []saga.Step{
			{
				Name: "KYC",
				Command: func(d saga.Data) (proto.Message, error) {
					return &onboardingv1.VerifyCustomer{OnboardingId: d["id"], Name: d["name"], Cpf: d["cpf"]}, nil
				},
				Succeeded:     events.TypeOf(&kycv1.CustomerVerified{}),
				Failed:        []string{events.TypeOf(&kycv1.CustomerRejected{})},
				FailureStatus: saga.Rejected,
				Reason:        reasonOf(&kycv1.CustomerRejected{}),
			},
			{
				Name: "IDENTITY",
				Command: func(d saga.Data) (proto.Message, error) {
					return &onboardingv1.ProvisionIdentity{OnboardingId: d["id"], Name: d["name"], Email: d["email"]}, nil
				},
				Succeeded: events.TypeOf(&identityv1.IdentityProvisioned{}),
				Failed:    []string{events.TypeOf(&identityv1.IdentityProvisionFailed{})},
				Record: func(d saga.Data, envelope *events.Envelope) error {
					var answer identityv1.IdentityProvisioned
					if err := envelope.DecodePayload(&answer); err != nil {
						return err
					}

					d["user_id"] = answer.GetUserId()

					return nil
				},
				Reason: reasonOf(&identityv1.IdentityProvisionFailed{}),
				Compensate: func(d saga.Data, reason string) (proto.Message, error) {
					return &onboardingv1.DeprovisionIdentity{OnboardingId: d["id"], UserId: d["user_id"], Reason: reason}, nil
				},
				Compensated: events.TypeOf(&identityv1.IdentityDeprovisioned{}),
			},
			{
				Name: "WALLET",
				Command: func(d saga.Data) (proto.Message, error) {
					return &onboardingv1.CreateWallet{OnboardingId: d["id"], UserId: d["user_id"], Name: d["name"], Currency: "BRL"}, nil
				},
				Succeeded: events.TypeOf(&walletv1.WalletCreated{}),
				Failed:    []string{events.TypeOf(&walletv1.WalletCreationFailed{})},
				Reason:    reasonOf(&walletv1.WalletCreationFailed{}),
			},
			{
				Name: "NOTIFY",
				Command: func(d saga.Data) (proto.Message, error) {
					return &onboardingv1.OnboardingCompleted{OnboardingId: d["id"], Email: d["email"], UserId: d["user_id"]}, nil
				},
			},
		},
		Rejected: func(d saga.Data, reason string) (proto.Message, error) {
			return &onboardingv1.OnboardingRejected{OnboardingId: d["id"], Reason: reason}, nil
		},
		Failed: func(d saga.Data, step, reason string) (proto.Message, error) {
			return &onboardingv1.OnboardingFailed{OnboardingId: d["id"], FailedStep: step, Reason: reason}, nil
		},
	}
}

// reasonOf reads the reason field of a failure event.
func reasonOf(template interface{ GetReason() string }) func(*events.Envelope) string {
	return func(envelope *events.Envelope) string {
		message := proto.Clone(template.(proto.Message))
		if envelope.DecodePayload(message) != nil {
			return envelope.Type
		}

		return message.(interface{ GetReason() string }).GetReason()
	}
}

type env struct {
	t      *testing.T
	pool   *pgxpool.Pool
	engine *saga.Engine
}

func newEnv(t *testing.T, def saga.Definition) *env {
	t.Helper()

	pool := testutil.NewPostgresPool(t)
	testutil.ApplyMigrations(t, pool, migrations...)

	engine, err := saga.NewEngine(def)
	require.NoError(t, err)

	return &env{t: t, pool: pool, engine: engine}
}

// inTx runs fn in a transaction, and commits it if fn succeeded.
func (e *env) inTx(fn func(ctx context.Context, tx pgx.Tx) error) error {
	ctx := context.Background()

	tx, err := e.pool.Begin(ctx)
	require.NoError(e.t, err)
	defer func() { _ = tx.Rollback(ctx) }()

	if err := fn(ctx, tx); err != nil {
		return err
	}

	return tx.Commit(ctx)
}

func (e *env) start() string {
	e.t.Helper()

	id := uuid.NewString()

	require.NoError(e.t, e.inTx(func(ctx context.Context, tx pgx.Tx) error {
		_, err := e.engine.Start(ctx, tx, id, saga.Data{"id": id, "name": "Maria", "email": "maria@example.com", "cpf": "52998224725"})
		return err
	}))

	return id
}

// answer delivers an answer of a step to its saga.
func (e *env) answer(sagaID string, message proto.Message) error {
	e.t.Helper()

	envelope, err := events.New(events.Metadata{AggregateID: sagaID, CorrelationID: "req-1", SagaID: sagaID}, message)
	require.NoError(e.t, err)

	return e.inTx(func(ctx context.Context, tx pgx.Tx) error { return e.engine.Handle(ctx, tx, envelope) })
}

func (e *env) instance(sagaID string) (*saga.Instance, []saga.HistoryEntry) {
	e.t.Helper()

	instance, history, err := e.engine.Get(context.Background(), e.pool, sagaID)
	require.NoError(e.t, err)

	return instance, history
}

// sent returns the types of the messages the saga wrote to its outbox, in order.
func (e *env) sent(sagaID string) []string {
	e.t.Helper()

	rows, err := e.pool.Query(context.Background(),
		"SELECT event_type FROM outbox WHERE aggregate_id = $1 ORDER BY created_at, id", sagaID)
	require.NoError(e.t, err)

	types, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(e.t, err)

	return types
}

// overdue moves the deadline of a saga to the past, as if its step had not answered for long.
func (e *env) overdue(sagaID string) {
	e.t.Helper()

	_, err := e.pool.Exec(context.Background(), "UPDATE saga_instances SET deadline_at = now() - interval '1 hour' WHERE saga_id = $1", sagaID)
	require.NoError(e.t, err)
}

func actions(history []saga.HistoryEntry) []string {
	result := make([]string, 0, len(history))
	for _, entry := range history {
		result = append(result, entry.Step+" "+entry.Action)
	}

	return result
}

func TestEngine_HappyPath(t *testing.T) {
	t.Parallel()

	e := newEnv(t, definition())
	id := e.start()

	instance, _ := e.instance(id)
	assert.Equal(t, saga.Running, instance.Status)
	assert.Equal(t, "KYC", e.engine.StepName(instance))
	assert.NotNil(t, instance.DeadlineAt, "The step waits for its answer until a deadline")

	require.NoError(t, e.answer(id, &kycv1.CustomerVerified{OnboardingId: id}))
	require.NoError(t, e.answer(id, &identityv1.IdentityProvisioned{OnboardingId: id, UserId: "user-1"}))
	require.NoError(t, e.answer(id, &walletv1.WalletCreated{OnboardingId: id, WalletId: "wallet-1"}))

	instance, history := e.instance(id)

	assert.Equal(t, saga.Completed, instance.Status)
	assert.Nil(t, instance.DeadlineAt)
	assert.Equal(t, "user-1", instance.Data["user_id"], "What a step answers is carried to the next ones")
	assert.Equal(t, []string{"VerifyCustomer", "ProvisionIdentity", "CreateWallet", "OnboardingCompleted"}, e.sent(id))
	assert.Equal(t, []string{
		"KYC STARTED", "KYC COMMAND_SENT", "KYC SUCCEEDED",
		"IDENTITY COMMAND_SENT", "IDENTITY SUCCEEDED",
		"WALLET COMMAND_SENT", "WALLET SUCCEEDED",
		"NOTIFY COMMAND_SENT", "NOTIFY SUCCEEDED", "NOTIFY FINISHED",
	}, actions(history))
}

// A failure undoes the earlier steps in reverse order, and each failure ends as it should.
func TestEngine_Failures(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		answers    []proto.Message
		wantStatus saga.Status
		wantSent   []string
		wantReason string
		wantStep   string
	}{
		{
			name:       "KYC rejects: nothing to undo",
			answers:    []proto.Message{&kycv1.CustomerRejected{Reason: "CPF on the deny list"}},
			wantStatus: saga.Rejected,
			wantSent:   []string{"VerifyCustomer", "OnboardingRejected"},
			wantReason: "CPF on the deny list",
			wantStep:   "KYC",
		},
		{
			name: "identity fails: KYC has nothing to undo",
			answers: []proto.Message{
				&kycv1.CustomerVerified{}, &identityv1.IdentityProvisionFailed{Reason: "e-mail already registered"},
			},
			wantStatus: saga.Failed,
			wantSent:   []string{"VerifyCustomer", "ProvisionIdentity", "OnboardingFailed"},
			wantReason: "e-mail already registered",
			wantStep:   "IDENTITY",
		},
		{
			name: "wallet fails: the identity is deprovisioned",
			answers: []proto.Message{
				&kycv1.CustomerVerified{}, &identityv1.IdentityProvisioned{UserId: "user-1"},
				&walletv1.WalletCreationFailed{Reason: "boom"}, &identityv1.IdentityDeprovisioned{UserId: "user-1"},
			},
			wantStatus: saga.Failed,
			wantSent:   []string{"VerifyCustomer", "ProvisionIdentity", "CreateWallet", "DeprovisionIdentity", "OnboardingFailed"},
			wantReason: "boom",
			wantStep:   "WALLET",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			e := newEnv(t, definition())
			id := e.start()

			for _, answer := range tt.answers {
				require.NoError(t, e.answer(id, answer))
			}

			instance, _ := e.instance(id)

			assert.Equal(t, tt.wantStatus, instance.Status)
			assert.Equal(t, tt.wantSent, e.sent(id))
			assert.Equal(t, tt.wantReason, instance.FailureReason)
			assert.Equal(t, tt.wantStep, instance.FailedStep)
			assert.Nil(t, instance.DeadlineAt)
		})
	}
}

func TestEngine_WaitsForTheCompensation(t *testing.T) {
	t.Parallel()

	e := newEnv(t, definition())
	id := e.start()

	require.NoError(t, e.answer(id, &kycv1.CustomerVerified{}))
	require.NoError(t, e.answer(id, &identityv1.IdentityProvisioned{UserId: "user-1"}))
	require.NoError(t, e.answer(id, &walletv1.WalletCreationFailed{Reason: "boom"}))

	instance, _ := e.instance(id)

	assert.Equal(t, saga.Compensating, instance.Status)
	assert.Equal(t, "IDENTITY", e.engine.StepName(instance), "It undoes the identity, the last step that did something")
	assert.NotNil(t, instance.DeadlineAt, "The compensation has a deadline too")
}

// Answers a saga does not wait for change nothing: duplicates, late answers, answers of another step.
func TestEngine_IgnoresWhatItDoesNotWaitFor(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		before  []proto.Message
		unasked proto.Message
	}{
		{name: "the same answer twice", before: []proto.Message{&kycv1.CustomerVerified{}}, unasked: &kycv1.CustomerVerified{}},
		{name: "an answer of a later step", before: nil, unasked: &walletv1.WalletCreated{}},
		{name: "a failure after the step succeeded", before: []proto.Message{&kycv1.CustomerVerified{}}, unasked: &kycv1.CustomerRejected{}},
		{
			name:    "an answer after the saga ended",
			before:  []proto.Message{&kycv1.CustomerRejected{Reason: "no"}},
			unasked: &kycv1.CustomerVerified{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			e := newEnv(t, definition())
			id := e.start()

			for _, answer := range tt.before {
				require.NoError(t, e.answer(id, answer))
			}

			before, history := e.instance(id)
			sent := e.sent(id)

			require.NoError(t, e.answer(id, tt.unasked))

			after, historyAfter := e.instance(id)

			assert.Equal(t, before, after, "The saga is untouched")
			assert.Equal(t, history, historyAfter)
			assert.Equal(t, sent, e.sent(id), "Nothing is sent")
		})
	}
}

// Two answers applied at once from the same version cannot both write.
func TestEngine_ConcurrentAnswersCannotBothApply(t *testing.T) {
	t.Parallel()

	e := newEnv(t, definition())
	id := e.start()
	ctx := context.Background()

	verified, err := events.New(events.Metadata{AggregateID: id, CorrelationID: "r", SagaID: id}, &kycv1.CustomerVerified{})
	require.NoError(t, err)

	first, err := e.pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = first.Rollback(ctx) }()

	second, err := e.pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = second.Rollback(ctx) }()

	// The first applies the answer and holds the row, uncommitted
	require.NoError(t, e.engine.Handle(ctx, first, verified))

	// The second reads the saga at the version the first is changing, and waits on its row
	result := make(chan error, 1)
	go func() { result <- e.engine.Handle(ctx, second, verified) }()

	require.Eventually(t, func() bool {
		var waiting int
		require.NoError(t, e.pool.QueryRow(ctx,
			"SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'").Scan(&waiting))

		return waiting == 1
	}, 10*time.Second, 10*time.Millisecond, "The second writer should wait for the row of the first")

	require.NoError(t, first.Commit(ctx))

	// Once the first commits, the version the second read is gone: its write is refused
	err = <-result

	require.ErrorIs(t, err, saga.ErrConcurrentUpdate)
	assert.False(t, retry.IsPermanent(err), "A concurrent update is temporary: the answer is applied again on the fresh version")

	instance, _ := e.instance(id)
	assert.Equal(t, "IDENTITY", e.engine.StepName(instance), "The answer was applied once")
	assert.Equal(t, []string{"VerifyCustomer", "ProvisionIdentity"}, e.sent(id), "The next command was sent once")
}

// A step that does not answer gets its command again, then fails and is undone with what came before.
func TestEngine_Expire(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		answers    []proto.Message
		expiries   int
		wantStatus saga.Status
		wantSent   []string
	}{
		{
			name:       "the command is sent again",
			expiries:   1,
			wantStatus: saga.Running,
			wantSent:   []string{"VerifyCustomer", "VerifyCustomer"},
		},
		{
			name:       "after the last attempt a step with nothing to undo fails the saga",
			expiries:   2,
			wantStatus: saga.Failed,
			wantSent:   []string{"VerifyCustomer", "VerifyCustomer", "OnboardingFailed"},
		},
		{
			// The identity may have been created without its answer arriving: it is undone too
			name:       "a step that times out is itself compensated",
			answers:    []proto.Message{&kycv1.CustomerVerified{}},
			expiries:   2,
			wantStatus: saga.Compensating,
			wantSent:   []string{"VerifyCustomer", "ProvisionIdentity", "ProvisionIdentity", "DeprovisionIdentity"},
		},
		{
			name:       "a compensation is sent until it is done",
			answers:    []proto.Message{&kycv1.CustomerVerified{}},
			expiries:   5,
			wantStatus: saga.Compensating,
			wantSent: []string{
				"VerifyCustomer", "ProvisionIdentity", "ProvisionIdentity",
				"DeprovisionIdentity", "DeprovisionIdentity", "DeprovisionIdentity", "DeprovisionIdentity",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			e := newEnv(t, definition())
			id := e.start()

			for _, answer := range tt.answers {
				require.NoError(t, e.answer(id, answer))
			}

			for range tt.expiries {
				e.overdue(id)

				handled, err := e.engine.Expire(context.Background(), e.pool)
				require.NoError(t, err)
				assert.Equal(t, 1, handled)
			}

			instance, _ := e.instance(id)

			assert.Equal(t, tt.wantStatus, instance.Status)
			assert.Equal(t, tt.wantSent, e.sent(id))
		})
	}
}

func TestEngine_ExpireLeavesSagasOnTime(t *testing.T) {
	t.Parallel()

	e := newEnv(t, definition())
	e.start()

	handled, err := e.engine.Expire(context.Background(), e.pool)

	require.NoError(t, err)
	assert.Zero(t, handled)
}

// An operator resumes a saga that waits, or cancels one that runs.
func TestEngine_ResumeAndCancel(t *testing.T) {
	t.Parallel()

	e := newEnv(t, definition())

	running := e.start()
	require.NoError(t, e.answer(running, &kycv1.CustomerVerified{}))

	require.NoError(t, e.inTx(func(ctx context.Context, tx pgx.Tx) error {
		_, err := e.engine.Resume(ctx, tx, running)
		return err
	}))
	assert.Equal(t, []string{"VerifyCustomer", "ProvisionIdentity", "ProvisionIdentity"}, e.sent(running), "Resume sends the command again")

	require.NoError(t, e.inTx(func(ctx context.Context, tx pgx.Tx) error {
		_, err := e.engine.Cancel(ctx, tx, running, "customer asked")
		return err
	}))

	instance, _ := e.instance(running)
	assert.Equal(t, saga.Compensating, instance.Status, "The identity step may have run: it is undone")
	assert.Equal(t, "cancelled: customer asked", instance.FailureReason)

	ended := e.start()
	require.NoError(t, e.answer(ended, &kycv1.CustomerRejected{Reason: "no"}))

	for name, operate := range map[string]func(ctx context.Context, tx pgx.Tx) error{
		"resume": func(ctx context.Context, tx pgx.Tx) error { _, err := e.engine.Resume(ctx, tx, ended); return err },
		"cancel": func(ctx context.Context, tx pgx.Tx) error { _, err := e.engine.Cancel(ctx, tx, ended, "x"); return err },
	} {
		assert.ErrorIs(t, e.inTx(operate), saga.ErrNotAllowed, "%s of a saga that ended", name)
	}

	assert.ErrorIs(t, e.inTx(func(ctx context.Context, tx pgx.Tx) error {
		_, err := e.engine.Resume(ctx, tx, uuid.NewString())
		return err
	}), saga.ErrNotFound)
}

func TestEngine_StartTwiceAndUnknownSagas(t *testing.T) {
	t.Parallel()

	e := newEnv(t, definition())
	id := e.start()

	err := e.inTx(func(ctx context.Context, tx pgx.Tx) error {
		_, err := e.engine.Start(ctx, tx, id, nil)
		return err
	})
	require.ErrorIs(t, err, saga.ErrAlreadyExists)

	err = e.answer(uuid.NewString(), &kycv1.CustomerVerified{})
	require.ErrorIs(t, err, saga.ErrNotFound)
	assert.True(t, retry.IsPermanent(err), "An answer to a saga that does not exist can never be applied")
}

func TestNewEngine_InvalidDefinitions(t *testing.T) {
	t.Parallel()

	command := func(saga.Data) (proto.Message, error) { return &kycv1.CustomerVerified{}, nil }
	valid := func() saga.Definition {
		return saga.Definition{
			Type: "x", AggregateType: "x", Timeout: time.Second, MaxAttempts: 1,
			Steps: []saga.Step{{Name: "A", Command: command, Succeeded: "Done"}},
		}
	}

	tests := []struct {
		name   string
		change func(*saga.Definition)
	}{
		{"no type", func(d *saga.Definition) { d.Type = "" }},
		{"no aggregate", func(d *saga.Definition) { d.AggregateType = "" }},
		{"no steps", func(d *saga.Definition) { d.Steps = nil }},
		{"no timeout", func(d *saga.Definition) { d.Timeout = 0 }},
		{"no attempt", func(d *saga.Definition) { d.MaxAttempts = 0 }},
		{"a step with no name", func(d *saga.Definition) { d.Steps[0].Name = "" }},
		{"a step with no command", func(d *saga.Definition) { d.Steps[0].Command = nil }},
		{"a compensation with no event", func(d *saga.Definition) {
			d.Steps[0].Compensate = func(saga.Data, string) (proto.Message, error) { return nil, errors.New("x") }
		}},
		{"a step before the last that awaits nothing", func(d *saga.Definition) {
			d.Steps = []saga.Step{{Name: "A", Command: command}, {Name: "B", Command: command, Succeeded: "Done"}}
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			def := valid()
			tt.change(&def)

			_, err := saga.NewEngine(def)

			require.ErrorIs(t, err, saga.ErrInvalidDefinition)
		})
	}

	_, err := saga.NewEngine(valid())
	require.NoError(t, err)
}

// Events of the same topics that no step waits for belong to no saga: they are ignored, not
// dead-lettered for want of a saga.
func TestEngine_IgnoresEventsNoStepWaitsFor(t *testing.T) {
	t.Parallel()

	e := newEnv(t, definition())

	require.NoError(t, e.answer(uuid.NewString(), &walletv1.WalletBlocked{WalletId: "w-1"}))
}

func TestEngine_FinishedIsCalledOnceWithTheEnding(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		answers []proto.Message
		want    saga.Status
	}{
		{name: "completed", answers: []proto.Message{
			&kycv1.CustomerVerified{}, &identityv1.IdentityProvisioned{}, &walletv1.WalletCreated{},
		}, want: saga.Completed},
		{name: "rejected", answers: []proto.Message{&kycv1.CustomerRejected{}}, want: saga.Rejected},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var endings []saga.Status

			def := definition()
			def.Finished = func(_ context.Context, instance *saga.Instance) { endings = append(endings, instance.Status) }

			e := newEnv(t, def)
			id := e.start()

			for _, answer := range tt.answers {
				require.NoError(t, e.answer(id, answer))
			}

			// A late duplicate after the end changes nothing, and ends nothing again
			require.NoError(t, e.answer(id, tt.answers[len(tt.answers)-1]))

			assert.Equal(t, []saga.Status{tt.want}, endings)
		})
	}
}
