-- One database and one login role per service. CONNECT is revoked from PUBLIC so a service
-- cannot open a session on a database it does not own.
--
-- Safe to run again: the Compose setup job runs this whenever the stack is brought up, so a
-- volume made before a service existed gets its database too.

SELECT format('CREATE ROLE %I LOGIN PASSWORD %L', name, name)
FROM unnest(ARRAY['transfer', 'fraud', 'ledger', 'onboarding', 'kyc', 'identity', 'wallet', 'notification', 'keycloak']) AS name
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = name)
\gexec

SELECT format('CREATE DATABASE %I OWNER %I', name, name)
FROM unnest(ARRAY['transfer', 'fraud', 'ledger', 'onboarding', 'kyc', 'identity', 'wallet', 'notification', 'keycloak']) AS name
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = name)
\gexec

SELECT format('REVOKE CONNECT ON DATABASE %I FROM PUBLIC', name)
FROM unnest(ARRAY['transfer', 'fraud', 'ledger', 'onboarding', 'kyc', 'identity', 'wallet', 'notification', 'keycloak']) AS name
\gexec

-- The login the Datadog Postgres check reads the statistics with (docs/observability.md):
-- pg_monitor only, no access to the data of any service. Unused without the Datadog overlay.
SELECT 'CREATE ROLE datadog LOGIN PASSWORD ''datadog''' WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'datadog')
\gexec

GRANT pg_monitor TO datadog;
