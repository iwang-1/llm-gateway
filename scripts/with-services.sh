#!/bin/sh
# Run one command against disposable databases. Never attach to a developer's
# usual Compose project, even when its containers are already running.
set -eu
cd "$(dirname "$0")/.."
project="gateway-test-$(python -c 'import uuid; print(uuid.uuid4().hex)')"
export GATEWAY_PG_PORT=0 GATEWAY_REDIS_PORT=0
compose() { docker compose -p "$project" -f docker-compose.yml "$@"; }
cleanup() { compose down --volumes >/dev/null; }
trap cleanup EXIT
trap 'exit 1' HUP INT TERM
compose up -d --wait
pg=$(compose port postgres 5432)
rd=$(compose port redis 6379)
export TEST_DATABASE_URL="postgresql://bridge:bridge@$pg/bridge"
export TEST_REDIS_URL="redis://$rd/0"
export REQUIRE_SERVICES=1
if [ "$#" -eq 0 ]; then
    set -- python -m pytest -q
fi
"$@"
