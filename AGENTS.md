# AGENTS.md

Go-based Bluesky custom feed generator that watches the AT Protocol firehose and filters posts into feeds via a keyword-matching pipeline. Deployed to Kubernetes at `baldsky.kyledev.co`.

## Project map

- `cmd/` — Cobra CLI commands (serve, publish, feed, update, delete, purge)
- `subscription/` — firehose consumer; owns `subscription.go` and pipeline matching
- `firehose/` — WebSocket dialer, cursor store, reconnect logic
- `feed/` — feed page query logic and metrics
- `server/` — HTTP handlers (gorilla/mux), rate limiting
- `db/` — Postgres driver (`postgres.go`), schema migrations, sqlc-generated code in `db/gen/`
- `worker/` — background worker
- `atproto/` — AT Protocol client helpers
- `config/` — Viper-based config loading
- `conformance/` — conformance tests

<important if="you need to run commands to build, test, lint, or generate code">

| Command | What it does |
|---|---|
| `go build ./...` | Build all packages |
| `go test ./...` | Run all tests |
| `go test -run TestName ./pkg/...` | Run a specific test |
| `go generate ./...` | Regenerate all gomock mocks (run from repo root) |
| `sqlc generate` | Regenerate `db/gen/` from SQL queries in `db/schema/` |
| `docker build .` | Build the Docker image |

Mocks live alongside their package in a `mocks/` subdirectory (e.g., `feed/mocks/`, `subscription/mocks/`).
</important>

<important if="you are writing or modifying tests">

## Unit Testing Conventions

### Structure
- One test function per method/function tested (e.g., `TestGetFeedPage`)
- Individual `t.Run` subtests within for each case — no table-driven tests

### Assertions
- Assert the full returned struct (`got` vs `want`), never partial field checks
- Capture and assert ALL return values including zero values on error paths
- Use `require` for preconditions (`require.NoError`, `require.ErrorIs`)
- Use `assert` for value comparisons (`assert.Equal`, `assert.ElementsMatch`)

### Mocks
- Use `gomock` with generated mocks from `go.uber.org/mock`
- Each `t.Run` subtest creates its own `gomock.Controller` and service instance
- For methods with runtime-generated fields (e.g., timestamps), capture the arg via `gomock.Do` and assert the captured struct after the call
- Prefer explicit matcher structs over `gomock.Any()` when verifying DB query params
</important>

<important if="you are modifying DB queries, adding new queries, or changing the schema">

- SQL queries live in `db/schema/queries/`; schema migrations in `db/schema/migrations/`
- After changing either, run `sqlc generate` to regenerate `db/gen/`
- The generated `Querier` interface in `db/gen/querier.go` is what the rest of the app depends on
</important>

<important if="you are adding or modifying mock files">

- Run `go generate ./...` from the repo root to regenerate all mocks
- Each interface's `//go:generate` directive lives in the package's `mocks/generate.go`
- Do not hand-edit files in any `mocks/` directory
</important>

<important if="you are working in the subscription, firehose, or feed pipeline packages">

## AT Protocol & Firehose Architecture

The firehose is a real-time WebSocket stream at XRPC endpoint `com.atproto.sync.subscribeRepos` (hosted by the BGS relay). It broadcasts every repository mutation network-wide as DAG-CBOR frames.

### Event Processing Pipeline

```
WebSocket frame (DAG-CBOR)
  └─► events.HandleRepoStream        (indigo — decodes frames, routes by event type)
        └─► parallel.Scheduler        (concurrency-limited goroutine pool)
              └─► RepoStreamCallbacks.RepoCommit
                    └─► handleCommit
                          ├─► Skip if evt.TooBig
                          ├─► repo.ReadRepoFromCar  (parse CAR blocks into repo view)
                          └─► for each op in evt.Ops:
                                ├─► Skip if path prefix != "app.bsky.feed.post/"
                                ├─► "delete" → handleDelete → PipelineStore.DeletePosts
                                └─► "create" → handleCreate
                                      ├─► rr.GetRecord → *bsky.FeedPost
                                      └─► for each Pipeline:
                                            ├─► shouldInsert (DID block, media gate, language, keyword match)
                                            └─► PipelineStore.InsertPost
                          └─► CursorStore.UpsertCursor (persist seq after all ops processed)
```

### Key `#commit` Fields

| Field | Type | Description |
|---|---|---|
| `seq` | int64 | Monotonically increasing sequence number — the firehose **cursor** |
| `repo` | string | DID of the account whose repo changed |
| `blocks` | bytes | CAR-encoded IPLD blocks for all changed records |
| `ops` | []RepoOp | List of mutations: `action` (`create`/`update`/`delete`), `path` (`collection/rkey`), `cid` |
| `tooBig` | bool | If true, `blocks`/`ops` are incomplete; must call `com.atproto.sync.getRepo` separately |

### Pipeline Matching (`shouldInsert`)

A post passes the pipeline when all applicable gates pass in order:
1. **DID block** — reject if author DID is in `blockedDIDs`
2. **Media gate** — if `requireMedia` is set, reject posts with no embed
3. **Language filter** — if languages declared, post must match at least one
4. **Keyword match** (`matches`):
   - **Primary keywords**: regex word-boundary match → immediate pass (unless an exclude also matches)
   - **Context keywords**: only pass if at least one configured context word also appears (disambiguates e.g. `"bald"` alone vs `"bald"` + `"scalp"`)
   - **Exclude keywords**: reject the post regardless of which keyword triggered

### Cursor Behaviour

The **firehose cursor** (`seq` integer) tracks position in the relay's event log — stored in the `cursors` DB table keyed by service URL. It is entirely separate from the **feed cursor** used for client-facing pagination.

- `cursor = 0`: connect without a cursor param; stream from live head (historical events missed)
- `OutdatedCursor`: relay pruned past the saved `seq`; sends `#info` then streams from current head — events in the gap are permanently lost
- `FutureCursor`: `seq` is ahead of relay; relay returns error frame; project logs and reconnects
- `ConsumerTooSlow`: relay drops connection; outer `Listen` loop reconnects with last saved cursor

`Listen` runs an infinite retry loop: on any error it logs, waits `reconnectDelay`, then calls `subscribe` again (which reloads the saved cursor).

### Key AT Protocol Identifiers

| Identifier | Format | Example |
|---|---|---|
| DID | `did:plc:<base32>` or `did:web:<domain>` | `did:plc:abc123...` |
| AT-URI | `at://<DID>/<collection>/<rkey>` | `at://did:plc:abc/app.bsky.feed.post/3jq...` |
| CID | Content-addressed DAG-CBOR hash | `bafyreia...` |
| TID | Base32-sortable timestamp ID (record key) | `3jqkl2abc7k2a` |
| NSID | Reverse-DNS collection identifier | `app.bsky.feed.post` |
</important>
