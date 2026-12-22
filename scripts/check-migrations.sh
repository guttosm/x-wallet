#!/usr/bin/env bash
# Applies every service's goose migrations to a fresh PostgreSQL, as a deploy would: the
# databases and logins of deploy/postgres/databases.sql first, then each service's migrations
# as its own login. Fails on the first migration that does not apply.
#
# Needs Docker. Usage: scripts/check-migrations.sh
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
goose_version=v3.30.2
image=postgres:17-alpine
port=${MIGRATIONS_PG_PORT:-55432}
container="x-wallet-migrations-$$"

cleanup() { docker rm -f "$container" > /dev/null 2>&1 || true; }
trap cleanup EXIT

docker run -d --name "$container" -e POSTGRES_PASSWORD=postgres -p "127.0.0.1:$port:5432" "$image" > /dev/null
for _ in $(seq 60); do
	docker exec "$container" pg_isready -U postgres -h 127.0.0.1 > /dev/null 2>&1 && break
	sleep 1
done
docker exec "$container" pg_isready -U postgres -h 127.0.0.1 > /dev/null

docker exec -i "$container" psql -U postgres -v ON_ERROR_STOP=1 -q < "$root/deploy/postgres/databases.sql"

for dir in "$root"/services/*/migrations; do
	db=$(basename "$(dirname "$dir")" -service)
	echo "→ migrate $db"
	go run "github.com/pressly/goose/v3/cmd/goose@$goose_version" -dir "$dir" \
		postgres "postgres://$db:$db@127.0.0.1:$port/$db?sslmode=disable" up
done
