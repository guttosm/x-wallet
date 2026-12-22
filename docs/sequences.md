# Sequences

The paths of both sagas, the happy one and each compensation. Dashed arrows are Kafka events, each written to the outbox of its publisher in the transaction of the change it announces and handled once through the inbox of its consumer. The states are in [transfers.md](transfers.md) and [onboarding.md](onboarding.md).

## Transfer: completed

Choreography: there is no coordinator, each service reacts to the event of the one before it. The transfer-service follows every event to keep the state of the transfer.

```mermaid
sequenceDiagram
    autonumber
    actor C as Customer
    participant G as Gateway
    participant T as transfer-service
    participant F as fraud-service
    participant L as ledger-service
    participant N as notification-service

    C->>G: POST /transfers (Bearer, Idempotency-Key)
    G->>T: token checked
    T->>T: transfer REQUESTED + TransferRequested in the outbox
    T-->>C: 202 Accepted, transfer_id
    T--)F: TransferRequested
    T--)L: TransferRequested (recorded, no money moves)
    F->>F: limit, daily and velocity rules
    F--)T: FraudApproved
    F--)L: FraudApproved
    Note over T: FRAUD_APPROVED
    L->>L: journal entry: source → transit
    L--)T: AccountDebited
    L--)L: AccountDebited
    Note over T: DEBITED
    L->>L: journal entry: transit → destination
    L--)T: AccountCredited
    Note over T: COMPLETED
    T--)N: TransferCompleted
    N->>N: e-mails to the sender and the receiver
    C->>G: GET /transfers/{id}
    G->>T: forwarded
    T-->>C: COMPLETED, timeline
```

## Transfer: rejected

Nothing was debited, so there is nothing to undo.

```mermaid
sequenceDiagram
    autonumber
    participant T as transfer-service
    participant F as fraud-service
    participant L as ledger-service

    T--)F: TransferRequested
    alt a fraud rule is broken
        F--)T: FraudRejected (reason)
        Note over T: REJECTED
    else approved, but the source cannot pay
        F--)L: FraudApproved
        F--)T: FraudApproved
        L->>L: balance below the amount: no entry
        L--)T: InsufficientFunds
        Note over T: REJECTED (insufficient funds)
    end
```

## Transfer: reversed

The destination refuses the credit (blocked, wrong currency): the ledger undoes the debit with a new entry, never by changing the first one.

```mermaid
sequenceDiagram
    autonumber
    participant T as transfer-service
    participant L as ledger-service
    participant N as notification-service

    L--)T: AccountDebited
    L--)L: AccountDebited
    L->>L: destination BLOCKED: no credit
    L--)T: CreditFailed (reason)
    L--)L: CreditFailed
    Note over T: COMPENSATING
    L->>L: journal entry: transit → source
    L--)T: DebitReversed
    Note over T: REVERSED
    T--)N: TransferReversed
    N->>N: e-mail to the sender, with the reason
```

A transfer that stays in a state that is not final longer than `TRANSFER_SLA` is found by the watchdog of the transfer-service, counted in `transfer.stuck` and put up for review ([transfers.md](transfers.md)).

## Onboarding: completed

Orchestration: the onboarding-service sends a command to each step and waits for its answer, in one transaction per move.

```mermaid
sequenceDiagram
    autonumber
    actor C as Customer
    participant O as onboarding-service
    participant K as kyc-service
    participant I as identity-service
    participant KC as Keycloak
    participant W as wallet-service
    participant L as ledger-service
    participant N as notification-service

    C->>O: POST /onboardings (Idempotency-Key)
    O->>O: saga RUNNING at KYC + VerifyCustomer in the outbox
    O-->>C: 202 Accepted, onboarding_id
    O--)K: VerifyCustomer
    K->>K: CPF check (stored by onboarding)
    K--)O: CustomerVerified
    O--)I: ProvisionIdentity
    I->>KC: find user by onboarding id, else create it with role customer
    I--)O: IdentityProvisioned (user_id)
    O--)W: CreateWallet
    W->>W: wallet ACTIVE, account wal-<id>
    W--)O: WalletCreated
    W--)L: WalletCreated
    W--)I: WalletCreated
    L->>L: opens the empty account
    I->>KC: wallet_id and account_id on the user
    O--)N: OnboardingCompleted
    Note over O: COMPLETED
    N->>N: welcome e-mail, recipient of the account
```

## Onboarding: rejected by KYC

The first step failed, so nothing was created and nothing is undone.

```mermaid
sequenceDiagram
    autonumber
    participant O as onboarding-service
    participant K as kyc-service

    O--)K: VerifyCustomer
    K->>K: invalid or deny-listed CPF
    K--)O: CustomerRejected (reason)
    Note over O: REJECTED
    O->>O: OnboardingRejected in the outbox
```

## Onboarding: wallet fails, login compensated

The steps before the failed one are undone, last first, each waiting for its confirmation.

```mermaid
sequenceDiagram
    autonumber
    participant O as onboarding-service
    participant I as identity-service
    participant KC as Keycloak
    participant W as wallet-service

    O--)I: ProvisionIdentity
    I->>KC: create user
    I--)O: IdentityProvisioned
    O--)W: CreateWallet
    W--)O: WalletCreationFailed (reason)
    Note over O: COMPENSATING
    O--)I: DeprovisionIdentity
    I->>KC: disable the user (kept as a trace)
    I--)O: IdentityDeprovisioned
    Note over O: FAILED
    O->>O: OnboardingFailed in the outbox
```

## Onboarding: a step does not answer

```mermaid
sequenceDiagram
    autonumber
    participant O as onboarding-service
    participant K as kyc-service

    O--)K: VerifyCustomer
    Note over K: down, or the answer is lost
    loop every ONBOARDING_DEADLINE_INTERVAL
        O->>O: deadline of the step passed?
    end
    O--)K: VerifyCustomer again (attempt 2, then 3)
    alt an answer arrives
        K--)O: CustomerVerified
        Note over O: on to IDENTITY
    else ONBOARDING_MAX_ATTEMPTS reached
        Note over O: the step fails: compensations start from it
    end
```

An operator can skip the wait with `POST /admin/onboardings/{id}/resume`, or undo a running onboarding with `…/cancel` ([onboarding.md](onboarding.md#operating-a-saga)).
