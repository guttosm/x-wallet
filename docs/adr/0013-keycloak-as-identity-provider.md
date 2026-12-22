# ADR-0013: Keycloak as the identity provider

- **Status:** Accepted
- **Date:** 2026-12-22

What is built on this decision, the realm, the clients and the identity-service, is in [docs/identity.md](../identity.md).

## Context

The platform has customers who sign in, and services that call each other. Both need an identity that can be checked without trusting the caller's word:

- a customer signs in once and then calls the APIs with a token
- an API has to know who is calling, so that a customer can only move money out of their own account
- an internal endpoint has to know that the caller is another service, and which one
- onboarding creates the customer's identity as one of its steps, and has to remove it if a later step fails

Identity is also the part of a payments product where building it yourself is least defensible.

## Decision

Use **Keycloak** (OpenID Connect and OAuth 2.0) as the identity provider, run in the Compose stack with a `wallet` realm imported from a versioned JSON file.

- **Customers** authenticate with a public client, and receive a signed JWT. The `sub` of the token is the identity of the customer, and the `customer` and `admin` roles say what they may do.
- **Services** authenticate with a confidential client using the client credentials grant, for internal and administrative endpoints.
- **APIs validate tokens locally.** A middleware checks the signature against the keys Keycloak publishes (JWKS, cached), the expiry, the issuer and the audience, and reads `sub` and the roles from the claims. No call to Keycloak per request. The gateway validates at the edge too, and the services do not rely on it.
- **Authorisation follows the token.** A customer can only start a transfer from the account linked to their `sub`. The same `sub` is the scope of the idempotency key ([ADR-0010](0010-idempotent-http-requests-with-transactional-key-store.md)), so one customer cannot replay another's request. Signing up is public and has no `sub`: its keys are kept apart, as ADR-0010 describes. A service with protected routes refuses to start without the settings that let it check a token.
- **Keycloak is reached by one service.** The identity-service is the only code that calls the Admin API. It creates users idempotently, looking one up by `external_id` before creating it, sets the `customer` role, stores the `wallet_id` attribute once the wallet exists, and disables or removes the user when the onboarding is compensated. The rest of the platform only sees events.

## Alternatives considered

- **Issue our own JWTs.** One signing key and a fixed user. It is a few lines of code, and it is not identity: no registration, no password reset, no key rotation, no roles, no audit, no standard flows for clients. Every one of those would be ours to write and to get wrong.
- **A hosted provider (Auth0, Cognito, Okta).** Less to run, and the right answer for many products. Rejected because it cannot run offline in the Compose stack, ties the demo to an account and a network, and hides the integration this project wants to show.
- **Ory Kratos and Hydra.** Lighter, and built from separate pieces. More assembly, a smaller admin surface, and fewer people who have run it, for no gain in what the project demonstrates.
- **Authentik, Dex, Zitadel.** Credible and lighter in places. Keycloak is the one most platform teams already operate, which makes the integration the most transferable.

## Consequences

- **A heavy dependency.** Keycloak needs a few hundred megabytes of memory and tens of seconds to start. The Compose stack gets bigger and slower to bring up, and only the services that need it wait for it.
- **Realm as code.** The realm, its clients and roles are a file in the repository, imported at startup, so a clean checkout gets the same identity setup as everybody else. Changes to it are reviewed like code.
- **Identity is a saga step, and can fail.** Keycloak being down fails the identity step of an onboarding, which is retried and, if it does not recover, compensated. APIs keep validating tokens from cached keys while it is down, so only sign-in and provisioning stop.
- **Tokens are valid until they expire.** A user disabled in Keycloak keeps working until their access token runs out. Short lifetimes are the control, and they are set in the realm.
- **The `sub` is a Keycloak identifier** and ends up in our tables, as the owner of a wallet and the scope of an idempotency key. Moving to another provider would need a mapping.
- **Admin API coupling stays in one place.** Replacing Keycloak means rewriting the identity-service and the middleware, not the other services.
