#!/usr/bin/env sh
# Fails when the unit tests of the domain layer (internal/entity of each service) cover less
# than the minimum. Usage: scripts/domain-coverage.sh [minimum percent, default 80]
set -eu

minimum="${1:-80}"
root="$(cd "$(dirname "$0")/.." && pwd)"
failed=0

for service in transfer-service fraud-service ledger-service kyc-service wallet-service notification-service; do
	dir="$root/services/$service"
	profile="$dir/domain-coverage.out"

	(cd "$dir" && go test -short -coverprofile="$profile" ./internal/entity/ > /dev/null)

	total="$(cd "$dir" && go tool cover -func="$profile" | awk '/^total:/ { sub("%", "", $NF); print $NF }')"
	rm -f "$profile"

	if awk -v total="$total" -v minimum="$minimum" 'BEGIN { exit !(total + 0 < minimum + 0) }'; then
		echo "FAIL $service domain coverage ${total}% (minimum ${minimum}%)"
		failed=1
	else
		echo "ok   $service domain coverage ${total}% (minimum ${minimum}%)"
	fi
done

exit "$failed"
