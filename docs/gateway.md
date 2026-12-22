# Gateway

Envoy ([`deploy/envoy/envoy.yaml`](../deploy/envoy/envoy.yaml)) is the one entrance of the stack: <http://localhost:8000>. Its admin interface, with the stats of every route and limit, is <http://localhost:9901>.

| Path | Service | Token |
|------|---------|-------|
| `/transfers…` | transfer-service | required |
| `/transfers/{id}/events` | transfer-service, without the 15s route timeout, for the stream | required |
| `/accounts/…` | ledger-service | required |
| `/onboardings…` | onboarding-service | none: signing up is how a customer gets one |
| `/admin/onboardings/…` | onboarding-service | required |
| `/admin/wallets/…` | wallet-service | required |
| `/healthz` | the gateway itself | none |

Any other path needs a token too, and then answers 404.

## Tokens at the edge

The `jwt_authn` filter checks the signature, the issuer (`http://localhost:8180/realms/wallet`) and the expiry of the token against the keys Keycloak publishes, fetched at start and cached for 5 minutes. A request without a token, or with one that is forged or expired, is a 401 from the gateway and never reaches a service.

The token is passed on, and the services check it again with its roles and ownership ([identity.md](identity.md#protecting-the-apis)): the gateway refuses early, it does not replace them. A customer asking for another customer's balance passes the gateway and gets a 404 from the ledger; a customer on an admin route gets a 403 from the service.

Envoy fetches the keys before the cluster of Keycloak is up, so its first log lines report a failed fetch; it fetches them again 5 seconds later.

## Rate limiting

The `local_ratelimit` filter keeps a token bucket per user and one per client address:

| Bucket | Key | Burst | Sustained |
|--------|-----|-------|-----------|
| per user | `sub` of the verified token | 20 | 10 requests/s |
| per address | the client address | 100 | 50 requests/s |

A request takes from every bucket it matches, and is a 429 when one is empty. The user is read from the claims the JWT filter verified (`payload_in_metadata`), not from a header, so it cannot be forged; requests without a token, such as sign-ups, are limited by address only. Every answer carries `x-ratelimit-limit`, `x-ratelimit-remaining` and `x-ratelimit-reset`.

The buckets live in each Envoy: with several replicas the limit is per replica. A shared limit would use Envoy's global rate limit service backed by Redis. Behind Docker's port publishing every host request arrives from the same address, so locally the per-address bucket is a limit for the whole host.

Checked live: 40 requests at once with one token got 8 429s, and another user's request right after went through.

```bash
TOKEN=$(curl -s -X POST http://localhost:8180/realms/wallet/protocol/openid-connect/token \
  -d grant_type=password -d client_id=wallet-app -d username=alice -d password=password | jq -r .access_token)
curl -i -H "Authorization: Bearer $TOKEN" http://localhost:8000/accounts/acc-001/balance
```

The load test (`make test-load`) calls the transfer-service directly, not through the gateway, so it measures the saga and not the limit.
