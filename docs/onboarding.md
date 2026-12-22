# Onboarding

A customer opens an account in one request; behind it, an orchestrated saga ([ADR-0011](adr/0011-choreography-for-transfers-orchestration-for-onboarding.md)) checks the documents, creates the login, opens the wallet and welcomes the customer. The onboarding-service owns the process; each step is another service, reached by commands and answering with events, all through the outbox and idempotent consumers.

```
KYC ──CustomerVerified──▶ IDENTITY ──IdentityProvisioned──▶ WALLET ──WalletCreated──▶ NOTIFY ──▶ COMPLETED
 │                          │                                  │
 CustomerRejected            IdentityProvisionFailed            WalletCreationFailed
 ▼                          ▼                                  ▼
REJECTED                   FAILED                       DeprovisionIdentity ──IdentityDeprovisioned──▶ FAILED
```

| Step | Command (wallet.onboarding.events) | Success | Failure | Compensation |
|------|-----------------------------------|---------|---------|--------------|
| KYC | `VerifyCustomer` | `CustomerVerified` | `CustomerRejected` → REJECTED | none |
| IDENTITY | `ProvisionIdentity` | `IdentityProvisioned` (records the user) | `IdentityProvisionFailed` → FAILED | `DeprovisionIdentity`, confirmed by `IdentityDeprovisioned` |
| WALLET | `CreateWallet` | `WalletCreated` (records wallet and account) | `WalletCreationFailed` → FAILED | none |
| NOTIFY | `OnboardingCompleted` | not awaited: the saga completes once it is sent | | |

The answers come on `wallet.kyc.events`, `wallet.identity.events` and `wallet.wallet.events`. Every message of an onboarding uses the onboarding as its aggregate, so its `aggregate_id` and `saga_id` are the `onboarding_id` and its messages stay in order; its `correlation_id` is the one of the request that started it.

## The engine

`pkg/saga` runs any orchestrated saga from a declarative `Definition`; the onboarding is `service.Definition` in the onboarding-service.

- **State**: `saga_instances` holds the current step, the status (RUNNING, COMPENSATING, COMPLETED, REJECTED, FAILED), what the steps learnt (`data`, JSONB), the attempts and deadline of the current step, and a `version`. `saga_history` records every command sent, answer, timeout, compensation and ending.
- **One transaction per move**: an answer is recorded in the inbox, the saga advanced and the next command written to the outbox, together. A crash at any point either did all of it or none of it.
- **Compensations**: when a step fails, the earlier steps that have a compensation are undone, last first, each waiting for its confirmation. The saga ends as the failed step decides: REJECTED for KYC, FAILED otherwise, with `OnboardingRejected` or `OnboardingFailed`.
- **Deadlines**: a step that does not answer within `ONBOARDING_STEP_TIMEOUT` (30s) gets its command again, up to `ONBOARDING_MAX_ATTEMPTS` (3) times; then it fails, and the compensations start from that step itself, since its command may have worked without its answer arriving. A compensation is sent until it is done. The deadlines are checked every `ONBOARDING_DEADLINE_INTERVAL` (5s), with `FOR UPDATE SKIP LOCKED` so replicas share them.
- **Concurrency**: every change is `UPDATE … WHERE version = ?`. Two answers of the same saga at once cannot both apply: the loser gets a temporary error and is applied again on the fresh version.
- **Answers it does not wait for**, such as a duplicate, a late answer after a timeout, or an event of another kind on the same topic, change nothing.

## API

```
POST /onboardings
Idempotency-Key: 8d0f2e4a-…
{"name": "Maria Silva", "email": "maria@example.com", "cpf": "529.982.247-25"}
```

A repeated key gets the first answer again only with exactly the same body; with another one it is a 409. Signing up is public, so its keys are shared by everybody: send a random one, such as a UUID.

202 with `onboarding_id` and `Location`. Only the format is checked here (422 otherwise): whether the CPF may open an account is the KYC step.

```
GET /onboardings/{id}
```

```json
{
  "onboarding_id": "01a242c2-3187-79de-a701-244b7c5482ee",
  "status": "COMPLETED",
  "current_step": "NOTIFY",
  "user_id": "…", "wallet_id": "…", "account_id": "wal-…",
  "history": [
    { "step": "KYC", "action": "STARTED", "at": "…" },
    { "step": "KYC", "action": "COMMAND_SENT", "detail": "VerifyCustomer", "at": "…" },
    { "step": "KYC", "action": "SUCCEEDED", "detail": "CustomerVerified", "at": "…" }
  ]
}
```

Unknown ids are 404. Each onboarding is counted in `saga.started`, `saga.completed`, `saga.failed` and `saga.compensated` with `saga_type:onboarding`, and timed in `saga.duration`: the Sagas dashboard shows both sagas side by side.

## KYC

The kyc-service answers `VerifyCustomer` with a mock document check. The CPF decides, so the results can be predicted in a demo or a test:

| CPF | Answer |
|-----|--------|
| check digits wrong, or all digits the same | `CustomerRejected`: invalid CPF |
| valid, ends in 0, e.g. `987.654.321-00` | `CustomerRejected`: CPF on the deny list |
| any other valid CPF, e.g. `529.982.247-25` | `CustomerVerified` |

The check takes `KYC_CHECK_LATENCY` (200ms), like a provider called over the network. The decision is stored by onboarding (`kyc_checks`, with a SHA-256 of the CPF, never the CPF itself), so a command the saga sends again gets the same answer and the customer is checked once.

For chaos tests the provider can be made unstable: `KYC_FAULT_ERROR_RATE` makes checks fail with a temporary error, retried by the consumer; `KYC_FAULT_TIMEOUT_RATE` leaves checks unanswered, which the saga resends after its deadline and fails after its last attempt.

## Identity

The identity-service creates the login (see [identity.md](identity.md#the-identity-service)): looked for by the onboarding id before it is created, with the role `customer`, disabled when the onboarding fails.

## Wallet

The wallet-service answers `CreateWallet`: the wallet of an onboarding is looked for first, so a command sent again gets the wallet already open; a new wallet is ACTIVE, with the ledger account `wal-<wallet id>`. `WalletCreated` carries both: the ledger opens the account from it (an empty CUSTOMER account in the currency of the wallet), and the identity-service records `wallet_id` and `account_id` on the login, from where they reach the tokens.

To show the compensation end to end, a wallet is refused on purpose for a customer whose name contains `WALLET_FAILURE_MARKER` (default `wallet-failure`), or for everyone with `WALLET_FORCE_FAILURE=true`: `WalletCreationFailed`, then `DeprovisionIdentity`, then FAILED.

An operator blocks and unblocks a wallet with `POST /admin/wallets/{id}/block` (`{"reason": "…"}`) and `…/unblock`. `WalletBlocked` and `WalletUnblocked` change the status of the account in the ledger, so a transfer to a blocked wallet fails at the credit and is reversed. Blocking a blocked wallet, or unblocking an active one, announces nothing.

## Operating a saga

`POST /admin/onboardings/{id}/resume` sends again what the onboarding waits for, now, without waiting for its deadline: for a step that missed its answer because a service was down. `POST /admin/onboardings/{id}/cancel` (`{"reason": "…"}`) undoes a running onboarding: its current step and the earlier ones are compensated, and it ends FAILED with "cancelled: …". Both need the role admin and an `Idempotency-Key`, which belongs to the operator who sends it; on an onboarding that is not in a state for them they answer 409.

Checked live, end to end: an onboarding completed with its login, wallet and ledger account, and a transfer into the new account; one named with the failure marker failed at WALLET and its login was disabled; a blocked wallet reversed a transfer and accepted the next one once unblocked.
