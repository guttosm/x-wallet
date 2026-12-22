# Identity

Keycloak is the identity provider ([ADR-0013](adr/0013-keycloak-as-identity-provider.md)). It runs in the Compose stack and imports the realm `wallet` from [`deploy/keycloak/wallet-realm.json`](../deploy/keycloak/wallet-realm.json) on its first start; after that the realm lives in its own database, `keycloak`.

| | |
|---|---|
| Admin console | <http://localhost:8180> (admin / admin) |
| Issuer | `http://localhost:8180/realms/wallet` |
| Token endpoint | `http://localhost:8180/realms/wallet/protocol/openid-connect/token` |

Tokens always name `http://localhost:8180/realms/wallet` as their issuer (`KC_HOSTNAME`), whether they were asked for from the host or from a container (`keycloak:8080`), so a token is valid wherever it came from.

## The realm

| Client | Kind | Used by |
|--------|------|---------|
| `identity-service` | confidential, service account with `manage-users`, `view-users`, `query-users` and the `kc-admin-api` scope | the identity-service, to create and disable users |
| `wallet-ops` | confidential, service account with the realm role `admin` | operators and services calling admin endpoints with client credentials |
| `wallet-app` | public, password grant and code flow with PKCE | customers; its tokens carry `account_id` and `wallet_id` |

Realm roles: `customer` (every onboarded customer) and `admin`. Demo users, password `password`: `alice` (`acc-001`), `bob` (`acc-002`), `carol` (`acc-003`), the accounts `make seed` opens.

The realm JSON is generated: the user profile config is a JSON string inside it. The attributes the wallet sets (`external_id`, `wallet_id`, `account_id`) are left out of the profile and may be set by administrators only (`unmanagedAttributePolicy: ADMIN_EDIT`).

Since Keycloak 26.8 the admin API only accepts tokens that carry the `kc-admin-api` client scope; the `identity-service` client has it as a default scope. Without it every call is a 401 ("Token is missing the required admin API scope").

```bash
# A customer token
curl -s -X POST http://localhost:8180/realms/wallet/protocol/openid-connect/token \
  -d grant_type=password -d client_id=wallet-app -d username=alice -d password=password

# An operator token
curl -s -X POST http://localhost:8180/realms/wallet/protocol/openid-connect/token \
  -d grant_type=client_credentials -d client_id=wallet-ops -d client_secret=wallet-ops-secret
```

## The identity-service

It answers the IDENTITY step of the onboarding and records the wallet on the login.

- **ProvisionIdentity**: the username of the user is the onboarding id, so it is looked for before it is created: a command sent again finds the user the first one made. The user gets the e-mail, the name, the attribute `external_id` and the realm role `customer`, then `IdentityProvisioned` carries its id. An e-mail another user has is a refusal: `IdentityProvisionFailed` ("e-mail already registered"), and the onboarding ends FAILED.
- **DeprovisionIdentity**: the user is disabled, not deleted, so the failed onboarding leaves a trace; a user that does not exist is fine. `IdentityDeprovisioned` confirms it either way.
- **WalletCreated**: `wallet_id` and `account_id` are set on the user, and reach the tokens of `wallet-app`.

Every call to Keycloak is idempotent and made before the answer is written to the outbox, so an event delivered twice does no harm. Keycloak being unreachable is a temporary error, retried with backoff; a refusal, such as a 400 or a 403, is permanent and dead-lettered. The readiness probe includes Keycloak.

Users are updated by reading their whole representation and writing it back: Keycloak replaces what a PUT leaves out, attributes included.

## Protecting the APIs

`pkg/auth` checks the access tokens of the realm against the keys Keycloak publishes (JWKS, refreshed in the background and when a token names an unknown key, so a key rotation needs no restart). Each service reads `AUTH_ISSUER` (the issuer the tokens must name) and `AUTH_JWKS_URL` (where the keys are, as the service reaches Keycloak); both come from its configuration ([development.md](development.md#configuration)). A service with protected routes **does not start** without them, or with only one of them: it never runs with an open API. Compose sets both for every service with an API.

| Route | Who |
|-------|-----|
| `POST /transfers` | a customer from their own account (`account_id` of the token); an admin from any |
| `GET /transfers/{id}` | a customer for a transfer they are part of; an admin any. Anything else is 404 |
| `GET /accounts/{id}/balance`, `/statement` | a customer for their own account; an admin any. Anything else is 404 |
| `POST /onboardings`, `GET /onboardings/{id}` | open: it is how a customer signs up |
| `POST /admin/onboardings/{id}/resume`, `/cancel` | admin only |
| `GET /admin/wallets/{id}`, `POST …/block`, `…/unblock` | admin only |

A request without a valid token is 401 with `WWW-Authenticate: Bearer`; a valid token without the role is 403. A resource the caller may not see answers like one that does not exist, so ids cannot be probed.

Services and operators reach the admin routes with **client credentials**: the `wallet-ops` client's service account has the realm role `admin`. The identity-service uses its own client the same way to call the admin API of Keycloak. The test suites and k6 ask for a `wallet-ops` token too (`tests/stack`).

Found while testing it live: a guard that authenticates by calling the authentication middleware runs the rest of the chain inside it, so the handler of an admin route ran before the role was checked. `auth.Guard` authenticates without running the chain, and its test asserts that the handler of a refused call never runs.
