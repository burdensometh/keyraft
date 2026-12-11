#!/bin/sh
set -eu
: "${COMPOSE_PROJECT_NAME:?set a unique Compose project name}"
export KEYRAFT_APP_IMAGE="${KEYRAFT_APP_IMAGE:-${COMPOSE_PROJECT_NAME}:keyraft}"
compose(){ docker compose -f compose.yaml --profile verify "$@"; }
cleanup(){
 status=$?
 trap - EXIT
 compose ps -a || true
 if [ "$status" -ne 0 ]; then
  compose logs --no-color --tail 40 init gateway publish consume writer-a writer-b reader || true
 fi
 if [ "${KEYRAFT_KEEP_PROJECT:-0}" != 1 ]; then
  compose down --volumes --remove-orphans || true
 fi
 exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
go_image="${KEYRAFT_GO_IMAGE:-golang:1.24.2-bookworm}"
proxy="${KEYRAFT_GOPROXY:-https://proxy.golang.org}"
build(){
 if [ -n "${KEYRAFT_BUILD_NETWORK:-}" ]; then
  docker build --network "$KEYRAFT_BUILD_NETWORK" "$@"
 else
  docker build "$@"
 fi
}
for img in "$go_image" "${KEYRAFT_POSTGRES_IMAGE:-postgres:16-alpine}" "${KEYRAFT_BROKER_IMAGE:-rabbitmq:3.13-alpine}" "${KEYRAFT_CLIENT_IMAGE:-python:3.12-alpine}"; do
 if ! docker image inspect "$img" >/dev/null 2>&1; then docker pull "$img"; fi
 docker image inspect --format '{{.Id}} {{json .RepoDigests}}' "$img"
done
build --progress=plain --target check --build-arg "GO_IMAGE=$go_image" --build-arg "GOPROXY=$proxy" .
build --progress=plain --target runtime --build-arg "GO_IMAGE=$go_image" --build-arg "GOPROXY=$proxy" -t "$KEYRAFT_APP_IMAGE" .
docker image inspect --format '{{.Id}}' "$KEYRAFT_APP_IMAGE"
compose up -d --wait --wait-timeout 100 gateway publish
compose up -d --no-deps writer-a writer-b reader
compose run --rm --no-deps check backlog
compose exec -T broker rabbitmqctl list_queues name messages_ready consumers
compose up -d --wait --wait-timeout 40 consume
compose run --rm --no-deps check moves
for client in writer-a writer-b reader; do
 test -n "$(compose ps --status running -q "$client")" || { echo "$client stopped during migration" >&2; exit 1; }
done
compose stop writer-a writer-b reader
fault_log="$(mktemp -t keyraft-fallback.XXXXXX)"
compose run --rm --no-deps check fallback >"$fault_log" 2>&1 &
fallback_pid=$!
await_fault() {
 for _ in $(seq 1 300); do
  if grep -q "FAULT $1" "$fault_log" 2>/dev/null; then return 0; fi
  kill -0 "$fallback_pid" 2>/dev/null || return 1
  sleep 0.2
 done
 return 1
}
heal_fault() {
 compose exec -T source psql -v ON_ERROR_STOP=1 -U keyraft -d keyraft -c \
  "ALTER TABLE keyraft_legacy DROP CONSTRAINT IF EXISTS keyraft_refuse_writes"
}
await_fault inject || { echo "fallback scenario stopped before the fault window" >&2; exit 1; }
compose exec -T source psql -v ON_ERROR_STOP=1 -U keyraft -d keyraft -c \
 "ALTER TABLE keyraft_legacy ADD CONSTRAINT keyraft_refuse_writes CHECK (false) NOT VALID"
if ! await_fault heal; then
 echo "fallback scenario stopped inside the fault window" >&2
 heal_fault || true
 exit 1
fi
if ! heal_fault || ! wait "$fallback_pid"; then
 cat "$fault_log" >&2 || true
 exit 1
fi
cat "$fault_log"
rm -f "$fault_log"
compose run --rm --no-deps check final
compose exec -T source psql -v ON_ERROR_STOP=1 -U keyraft -d keyraft -c "SELECT site, current_database(), pg_postmaster_start_time() FROM keyraft_site"
compose exec -T target psql -v ON_ERROR_STOP=1 -U keyraft -d keyraft -c "SELECT site, current_database(), pg_postmaster_start_time() FROM keyraft_site"
compose exec -T source psql -v ON_ERROR_STOP=1 -U keyraft -d keyraft -c "SELECT tableoid::regclass AS part, count(*) FROM keyraft_legacy GROUP BY 1; SELECT tableoid::regclass AS part, count(*) FROM keyraft_range GROUP BY 1"
compose exec -T target psql -v ON_ERROR_STOP=1 -U keyraft -d keyraft -c "SELECT tableoid::regclass AS part, count(*) FROM keyraft_range GROUP BY 1; SELECT applied,applied_batches FROM keyraft_progress WHERE singleton"
if [ -n "${KEYRAFT_AUTHOR_ENTRY:-}" ]; then
 sh "$KEYRAFT_AUTHOR_ENTRY"
fi
