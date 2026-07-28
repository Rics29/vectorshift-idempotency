# Design Notes

## Goal

Make mutating HTTP endpoints safe to retry on a single node using an in-memory idempotency layer. Clients send `Idempotency-Key`; the middleware ensures at-most-once handler execution per key + request identity, and coherent responses for concurrent retries.

## Core model

Each idempotency key maps to a record with three conceptual states:

1. **Processing** — first request is executing the handler.
2. **Completed (replayable)** — terminal response is cached and returned to retries.
3. **Completed (non-replayable)** — terminal response is returned to concurrent waiters, but the key is not stored for future retries.

Request identity is a SHA-256 of `method + path + body`. Same key with different identity returns **409 Conflict**.

## Decision: concurrent retry while first execution is running

**Choice:** The first request becomes the *leader* and runs the handler. Later requests with the same key + identity block on a per-entry `done` channel until the leader finishes, then receive the same stored response.

**Rejected:** Polling with timeouts — adds latency and complexity without benefit on one node.

**Rejected:** Immediately returning `409` or `425 Too Early` — forces clients to implement backoff/retry loops instead of simply waiting for the in-flight result.

## Decision: same key, different body or route

**Choice:** Return **409 Conflict** before invoking the handler. The fingerprint includes method, path, and body.

**Rejected:** Silently running the new request — would break idempotency guarantees and could double-mutate state.

**Rejected:** Returning the old cached response for a different body — hides client bugs and can return wrong data.

## Decision: which failures replay vs re-execute

**Choice (Stripe-style):**

| Status | Behavior |
|--------|----------|
| 2xx, 4xx | Cached and replayed |
| 5xx | Returned to concurrent waiters; **not** cached, so a later retry re-executes the handler |

Rationale: 4xx means the server reached a definitive outcome (bad input, conflict, etc.). 5xx is treated as transient infrastructure/handler failure where a retry may succeed.

**Rejected:** Cache everything including 5xx — retries would never get a second chance after transient outages.

**Rejected:** Cache nothing on error — clients repeating the same bad request would re-hit downstream dependencies unnecessarily.

## Decision: requests without a key

**Choice:** Pass through unchanged. Idempotency is opt-in.

**Rejected:** Rejecting all mutating requests without a key — too opinionated for a library; policy belongs at the API gateway or route level.

## Decision: bounded memory

**Choice:** Configurable `TTL` (default 24h) and `MaxEntries` (default 10,000). Expired entries are removed on access. When at capacity, least-recently-used completed entries are evicted.

Processing entries count toward the cap; eviction removes the oldest key in the LRU list.

**Rejected:** Unbounded `map` — violates the brief and fails in production.

**Rejected:** Fixed-size ring buffer without LRU — evicts arbitrary keys and can drop hot entries.

## Concurrency

All store mutations happen under one `sync.Mutex`. Per-entry `done` channels coordinate waiters without busy loops. The test suite runs with `-race`.

**Rejected:** `sync.Map` — still need coordinated eviction, TTL, and per-key wait semantics; a single mutex on a small store is simpler and fast enough for this scope.

## Multi-node / persistence (out of scope)

This implementation is single-node and in-memory. To extend:

1. **Shared store** — Redis/DynamoDB with atomic `SET NX` to elect a leader, plus stored response blobs.
2. **Processing TTL** — if a node dies mid-handler, release the lock after a timeout so another node can take over (risk: duplicate execution unless handlers are also idempotent).
3. **Fingerprint + key as composite primary key** — same mismatch rules apply.
4. **Replay policy** — unchanged; only the storage backend changes.

## API surface

```go
store := idempotency.NewStore(idempotency.Config{TTL: 24*time.Hour, MaxEntries: 10_000})
handler := idempotency.Middleware(store, idempotency.Config{})(myHandler)
```

Kept intentionally small: one middleware constructor, one store, one config struct.
