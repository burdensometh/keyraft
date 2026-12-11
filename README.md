# KeyRaft

KeyRaft is a small PostgreSQL-backed registry with stable integer keys. Its original store organizes version rows into UTC-month partitions. Operators can move a half-open key interval to a range placement on another PostgreSQL instance while clients keep writing and scanning. A later move can bring part of that interval back onto a new range placement on the original instance.

- Keys are in `[0, 1000000000)`. A deleted key keeps its revision history and disappears from current reads. An empty string is a valid value.
- Each write batch is atomic. Requests with an identical client, request ID and body return the stored receipt. Reusing an ID with a different body conflicts. Optional `if_revision` conditions include tombstones and use revision 0 for a never-written key.
- PostgreSQL A commits the logical version, applicable A projections and an outbox transaction. RabbitMQ delivers each confirmed batch, including batches with no B mutations. A separate consumer applies the destination versions and its checkpoint atomically in PostgreSQL B.
- Each range view pins the route and an inclusive commit sequence. It reads versions from the two physical stores. A view touching a B-owned interval uses B's applied checkpoint. Use `minimum_sequence` to require a write receipt's sequence. HTTP 503 with `sequence_pending` means the minimum is temporarily unavailable.
- A migration cycles through `copying`, `copied`, `verified` and `cutover`. Before finish, either revert or continue forwarding live changes to both copies. Cleanup is separate, waits for overlapping pinned views, and drops an empty range partition when its entire placement is retired. Partial retirement deletes only the requested keys. PostgreSQL can reuse space after vacuuming.
- After cutover, versions mirrored to the original home are replayed from a catalog backlog in commit order. A temporarily refusing old home cannot block commits on the new owner, and accepted receipts stay readable. Rollback answers `sequence_pending` until the backlog drains; readiness reports the depth as `mirror_pending`. Finishing the move closes the rollback window and discards whatever is still queued.

## Launch the isolated topology

The Compose project uses two independent PostgreSQL containers, RabbitMQ, gateway, publisher and consumer. Its internal network exposes no host ports. All example credentials are for these isolated containers. For a disposable verification run, use a unique Compose project name.

```sh
COMPOSE_PROJECT_NAME=keyraft-smoke sh verify/run.sh
```

This builds both Go commands and runs the Go static and unit checks in Docker. It then starts two writer containers from separate seeds, plus a reader. It observes a broker backlog before starting the consumer. Writes overlap copying, cutover, revert and a later partial move back. A later stage refuses writes on the original home after cutover, keeps writing through the target while rollback stays blocked, then heals, lets the backlog drain and reverts onto the backfilled range. The script checks snapshots, interval boundaries and physical locations. It records direct PostgreSQL and RabbitMQ outputs. Set `KEYRAFT_KEEP_PROJECT=1` for an interactive inspection afterward.

Run the same scenario against independently resolved images by setting `KEYRAFT_GO_IMAGE`, `KEYRAFT_POSTGRES_IMAGE`, `KEYRAFT_BROKER_IMAGE` and `KEYRAFT_CLIENT_IMAGE`. Set `KEYRAFT_GOPROXY` for a Go proxy reachable by the build container.

## Operator commands

When issuing commands from a retained Compose topology, give `docker compose` the same project name and `KEYRAFT_APP_IMAGE` used above. The gateway container's local client already has the gateway URL and operator token.

```sh
export COMPOSE_PROJECT_NAME=keyraft-smoke KEYRAFT_APP_IMAGE=keyraft-smoke:keyraft
docker compose exec -T gateway /bin/keyraftctl put -request first 42 panel-42
docker compose exec -T gateway /bin/keyraftctl move preview -start 40 -end 50 -to b
docker compose exec -T gateway /bin/keyraftctl move start -start 40 -end 50 -to b
docker compose exec -T gateway /bin/keyraftctl move advance -publish 2
docker compose exec -T gateway /bin/keyraftctl move readiness 2
docker compose exec -T gateway /bin/keyraftctl export -start 40 -end 50
docker compose exec -T gateway /bin/keyraftctl move advance -finish -cleanup 2
docker compose exec -T gateway /bin/keyraftctl inventory b
```

Use the ID returned by `move start`. Without `-publish`, `move advance` stops at verified. The `-finish` flag closes the rollback window after publication. `move readiness` is an observation of current state. Mutation commands recheck state in their own transactions. `publication`, `broker`, `locations`, `inventory` and `audit` provide checkpoint, queue, physical and catalog views.

`keyraftctl ingest` imports NDJSON change objects using an explicit job identity. Every bounded batch prints its own receipt. Rerunning the same job with identical input recovers original acknowledgements. Use the same batch size on resume. `export` writes a snapshot header, sorted versions and a checksum trailer. For a bounded segment, `-pages` leaves the view available to resume by ID and cursor. `check-export` validates ordering, completeness and row bytes. `diff-exports` compares two complete exports of the same interval without materializing them in memory.

## HTTP endpoints

The JSON API uses `{"error":{"code":"revision_conflict","message":"..."}}` for application faults. Management paths require the configured bearer token. The documented limits apply per request. PostgreSQL and RabbitMQ identities are configured via `KEYRAFT_A_DSN`, `KEYRAFT_B_DSN`, `KEYRAFT_AMQP` and `KEYRAFT_QUEUE`. This reference topology is intended for an isolated deployment network.

| Entry | Behavior |
| --- | --- |
| `POST /v1/records` | Accepts `{"client":"writer","request":"one","changes":[{"key":10,"value":"x","if_revision":0}]}` |
| `GET /v1/records?start=10&end=22&limit=20` | Current read. If truncated, opens a view and returns its cursor |
| `GET /v1/records/{key}`, `.../{key}/history` | Current physical read or descending catalog revision history |
| `GET /v1/receipts/{client}/{request}` | Read the original committed acknowledgement |
| `POST /v1/views` | Accepts `{"span":{"start":10,"end":22},"ttl_seconds":60,"minimum_sequence":1}` |
| `GET /v1/views/{id}?after=10&limit=20` | Resume an exclusive cursor in the pinned view |
| `PUT /v1/views/{id}`, `DELETE /v1/views/{id}` | Refresh TTL or release |
| `POST /v1/admin/moves`, `.../moves/preview` | Start or preview a plan containing span, destination and optional expected route |
| `POST /v1/admin/moves/{id}/{action}` | Bounded `copy`, `verify`, `cleanup` steps and `cutover`, `revert`, `finish` transitions |
| `GET /v1/admin/moves/{id}/readiness` | Compare source and target footprints and report conditions on actions |
| `GET /v1/admin/views/{id}/audit` | Compare actual versions against the separate catalog under the same view |

The normal implementation serializes commits and control actions around a catalog row. It admits one migration in a single currently owned interval at a time, performs bounded copy steps, and provides snapshot consistency across independent storage sites. It checks existing source and target against the catalog at the migration fence and checks destination progress when publishing. The normal update stream owns the physical projections.
