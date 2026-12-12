# PoolBallast

PoolBallast coordinates storage reservations, staged uploads and online consolidation between two bounded pools. PostgreSQL records each intent and the authoritative object generation. Each storage node owns its own preallocated arena, contiguous extents and durable receipts. Temporary pieces consume space as soon as the node grants a reservation. A confirmed object occupies its extent until deletion, replacement or the final source-cleanup phase of a merge.

## Start it as an ordinary user

Use Go 1.24.2 on Linux and an isolated, provisioned PostgreSQL database. The database account needs permission to create tables in its schema. Use a clean database for each independent run.

```sh
export BALLAST_DSN='postgres://ballast:ballast-lab@db:5432/ballast?sslmode=disable'
go build -o ./ballast ./cmd/poolballast
./ballast lab -state ./run
```

The control plane serves http://127.0.0.1:8100. Two child agent processes listen on 8101 and 8102. They use file-backed arenas under `run/north` and `run/south`. Restart with the same state and connection string to recover the same session. Each node expects a fixed name, capacity, block size and directory. The lab configures 16 MiB per node with 4 KiB blocks by default. Ports are configurable with `-control`, `-north` and `-south`. Use a fresh catalog if you change the registered node addresses.

For full control over individual node startup and failure recovery, launch these processes in separate terminals with the same database and arena settings.

```sh
./ballast agent -pool north -listen 127.0.0.1:8101 -volume run/north
./ballast agent -pool south -listen 127.0.0.1:8102 -volume run/south
./ballast control
curl -fsS -X POST http://127.0.0.1:8100/v1/pools -H 'Content-Type: application/json' \
  -d '{"name":"north","endpoint":"http://127.0.0.1:8101"}'
curl -fsS -X POST http://127.0.0.1:8100/v1/pools -H 'Content-Type: application/json' \
  -d '{"name":"south","endpoint":"http://127.0.0.1:8102"}'
```

The HTTP endpoints are intended for a private storage lab. The control process does not require access to node files. A pre-provisioned database and ordinary writable directories suffice to run the entire lab without host administration.

## Upload, read and move an object

```sh
printf 'sample payload' > run/example.bin
./ballast put -pool north -name sample -id first-sample run/example.bin
./ballast request /v1/pools/north/inventory
./ballast request -method POST -json '{"id":"rebalance-01","source":"north","target":"south"}' /v1/merges
./ballast request /v1/merges/rebalance-01/items
./ballast request -method POST /v1/merges/rebalance-01/advance
./ballast request /v1/pools/south/audit
./ballast request -method POST /v1/merges/rebalance-01/advance
./ballast request /v1/objects/sample
./ballast request /v1/objects/sample/bytes
./ballast request -method POST /v1/merges/rebalance-01/advance
./ballast request -method POST /v1/merges/rebalance-01/advance
```

One advancement copies and seals one object, switches its locator, retires its old extent, or marks an exhausted plan complete. The target copy and the authoritative catalog location can be observed separately. New plans enumerate the source's currently published objects. A copy may temporarily occupy physical blocks on both sides. Source blocks become allocatable again after cleanup succeeds on the original agent.

## Reserve an import batch as a group

An import batch must ring-fence the space for all of its objects before any of them may upload. `POST /v1/reservation-groups` takes a `group_id`, a `ttl_seconds` and one `items` list of `object`, `pool`, `size` and `expected_generation` per object, and settles the whole batch atomically:

- The batch commits only when every item fits on its node. Each item then appears as an ordinary reservation named `group_id.object`, ready for the usual chunk and confirm flow.
- If any item cannot be placed, the whole batch is rejected. Every extent the group already holds is released on the nodes and every catalog row of the group is released, so neither side keeps a placeholder of the group.
- Batches that race for the same free extents are settled one at a time per pool. Only a batch that still fits in its entirety at commit receives the promise; the others are rejected and leave nothing behind.
- The group intent is recorded before any node is asked for space. If the control plane stops mid-allocation, repeating the same group document finishes the attempt and always yields the one recorded outcome: the committed view with its original tokens, or the recorded rejection. Placeholders belonging to other requests are never touched.

Keep the exact same document on retry: a group id is bound to its first completed outcome, and a changed document is refused with a conflict. `GET /v1/reservation-groups/{id}` shows the recorded state with the per-item reservations and their physical receipts. Groups left undecided past their deadline are settled as rejected by the reservation sweep.

## API reference

All mutations use JSON or raw chunk bytes. Capacity and offsets are bytes except fields explicitly suffixed in blocks. An individual chunk is limited to 1 MiB. Synthetic files may contain any bytes.

| Endpoint | Contract |
| --- | --- |
| `POST /v1/reservations` | `request_id`, `object`, `pool`, `size`, `ttl_seconds` and `expected_generation`. Use generation zero for create. Keep the same request ID and tuple on retry. |
| `POST /v1/reservation-groups` | `group_id`, `ttl_seconds` and `items` of `object`, `pool`, `size`, `expected_generation`. Atomically reserves the whole batch; repeat the same document on retry. |
| `GET /v1/reservation-groups/{id}` | Recorded batch state with per-item reservations and physical receipts. |
| `GET /v1/reservations/{id}` | Catalog state and the node's physical receipt, when available. |
| `PUT /v1/reservations/{id}/chunks?offset=N` | Contiguous staging. A replay within the committed prefix must match its bytes. |
| `POST /v1/reservations/{id}/confirm` | Seal complete data and commit an authoritative generation. |
| `DELETE /v1/reservations/{id}` | Release a reservation without a published result. Release of a delivered object uses object deletion. |
| `GET /v1/objects?pool=&after=&limit=` | Ordered directory by object name with a keyset cursor. |
| `GET /v1/objects/{name}` | Current location, size, digest and generation. |
| `GET /v1/objects/{name}/bytes?offset=N&limit=N` | Read bytes from the object, clamped to the published size. |
| `DELETE /v1/objects/{name}?generation=N` | Delete that generation and enqueue the physical retirement. |
| `GET /v1/pools/{pool}/inventory` | Active real extents, staged/sealed counts, largest free region and node revision. |
| `GET /v1/pools/{pool}/audit` | Independently captured SQL and physical views. |
| `GET /v1/pools/{pool}/scrub?after=&limit=` | Compare recorded object digests with the current arena bytes. |
| `POST /v1/merges` | `id`, `source` and `target` identify a merge. |
| `GET /v1/merges/{id}` and `GET /v1/merges/{id}/items` | Persisted plan and item states. |
| `POST /v1/merges/{id}/advance` | Attempt one state transition. |
| `POST /v1/sweeps/reservations` | Expire temporary reservations and retry their pending releases. |
| `POST /v1/sweeps/retirements` | Retry queued retirements. |
| `GET /v1/events?subject=&after=&limit=` | Journal page using sequence as its cursor. |

A node also serves `/v1/inventory`, `/v1/pieces/{token}` and `/v1/pieces/{token}/verify`. The node filesystem supplies the bytes used for verification. Query the provisioned PostgreSQL database using `psql "$BALLAST_DSN"` when direct evidence is helpful. Tables include `reservations`, `objects`, `merge_items` and `retirements`.

### Inspect workload and capacity

Use `GET /v1/node-status` to verify each registered agent and its arena length. `GET /v1/pools/{pool}/activity` reads the control-plane ledger. `GET /v1/pools/{pool}/space?size=8192&size=65536&windows=8` shows hole sizes, fit counts and occupancy by physical region. `POST /v1/quotes` takes `pools` and a list of `objects` with `name` and `bytes`. It simulates ordered first fit against each pool's observed revision and creates no reservation.

`GET /v1/reservations?pool=north&status=active&before=2026-12-31T00:00:00Z` lists live claims and expiry totals. `GET /v1/merges/{id}/overview` shows durable stage counts and recent failures. `GET /v1/retirements` lists pending and completed releases. `GET /v1/pools/{pool}/evidence/{token}` combines claims, the currently observed piece, and any physical receipt for that token.

Use `./ballast get -name sample -output run/copy.bin` to download in verified ranges. It checks the generation and digest before publishing the local file. `./ballast worker -once` runs a bounded maintenance pass using the same catalog and agents. Run `./ballast worker` for periodic advancement and sweeps. For a stopped agent, `./ballast disk-check -volume run/north -digests` reads the persisted allocation map and verifies sealed bytes against their digests.

## Run the native checks

```sh
go test ./...
python3 -B verify/smoke.py
python3 -B verify/groups.py
```

The smoke scenario uses a fresh registered lab and verifies concurrent uploads, duplicate chunks, catalog cutover, raw-byte identity, physical capacity and cleanup. The groups scenario starts its own lab processes and verifies atomic batch reservations: all-or-nothing rejection with no leftover placeholders, racing batches, idempotent replay and control-plane crash recovery. To use independent Linux containers, bring up the included Compose stack and run the same Python driver. The image build downloads the pinned Go module, while all storage operations run on the isolated lab network.
