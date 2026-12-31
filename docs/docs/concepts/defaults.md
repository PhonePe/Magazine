# Defaults

## `AerospikeStorageConfig`

| Field | Default | Notes |
|---|---|---|
| `namespace` | — | Required. |
| `dataSetName` | — | Required. Prefixed with the farm ID for `LOCAL` scope. |
| `metaSetName` | — | Required. Prefixed with the farm ID for `LOCAL` scope. |
| `recordTtl` | `2592000` (30 days) | Positive, or `-1` (never expire; requires `metaDataTtl = -1`). |
| `metaDataTtl` | `5184000` (60 days) | **Greater than** `recordTtl`, or `-1` (never expire). |
| `durableDelete` | `true` | Deletes leave tombstones (survive cold restarts, replicate over XDR). **Enterprise Edition only: set `false` on Community Edition**, which rejects durable deletes. |
| `shards` | `8` | Creation default only — see below. |
| `allowShardIncrease` | `false` | Must be set to widen an existing magazine. |
| `settings` | `MagazineSettings` defaults | See below. |

### `settings` (`MagazineSettings`)

How the magazine behaves. `metadataMode` is creation-time (persisted with a new magazine, ignored for an existing one); everything else applies at runtime.

| Field | Default | Notes |
|---|---|---|
| `metadataMode` | `POINTERS_AND_COUNTERS` | `POINTERS_ONLY` skips counters. Creation-time only, persisted with the magazine (map bin `SETTINGS` on its shard configuration). In `POINTERS_ONLY`, load/fire counters are neither written nor stored; `getMetaData` reports counters equal to the pointers. An existing magazine keeps its mode. |
| `activeShardRefreshSeconds` | `8` | Primary lever on steady-state read load. |
| `activeShardRefreshJitterPercent` | `50` | Each refresh lands uniformly within refresh ± this percent, so instances don't refresh in step. 0..100. |
| `maxFireHoleSkips` | `512` | Bounds `fire()`; exhausting it raises `RETRIES_EXHAUSTED`. |
| `inFlightWriteWaitMs` | `1000` | How long `fire()` waits on a claimed slot with neither data nor a hole marker (its load may still be writing). Set above the longest a load's data write can take. Minimum `10`. |
| `metricsEnabled` | `true` | Publishes to Micrometer's global registry unless a `meterRegistry` is set on the builder. |
| `fireHistoryEnabled` | `false` | Records delivery-time checkpoints, which `firePointerBefore` reads. Off by default: the checkpoint map rides the pointer record. |
| `fireHistoryWindowSeconds` | `300` | Seconds per checkpoint, and so the resolution of every `firePointerBefore` answer. Background writes are spread over the first half of each window; not configurable. |
| `fireHistoryEntries` | `32` | Checkpoints retained per shard. Evicted by **count**, not age. |

### `metaDataTtl` must outlive `recordTtl`

Enforced at construction. `fire()` reads the metadata record to locate the next data record, so
metadata expiring first would make live data unreachable and indistinguishable from an
uninitialised magazine. `-1` (never expire) is allowed for metadata, and for records only when
metadata is also `-1`.

### `shards` is a creation default, not a setting

The **persisted** shard count is authoritative. When a magazine already exists, its stored count is
adopted and `shards` is ignored — which is what lets one storage instance serve magazines with
differing shard counts.

| Situation | Behaviour |
|---|---|
| `shards` == persisted | Used as-is. |
| `shards` < persisted | Persisted count adopted, logged at INFO. **Not an error** — shards cannot be narrowed. |
| `shards` > persisted, `allowShardIncrease` false | Persisted count adopted, logged at INFO. |
| `shards` > persisted, `allowShardIncrease` true | Widened and persisted via a guarded update. |
| Unsharded (≤1) → sharded, magazine drained | Promoted, logged at WARN. Records under the flat key layout are abandoned and expire with their TTL. |
| Unsharded (≤1) → sharded, records undelivered | `INVALID_SHARDS`. Flat-layout keys carry no `SHARD_<n>` fragment, so those records would become unreachable. |

Boot never rewrites persisted shard state unless you explicitly opt in.

### Contention at the tail of a magazine

As a magazine drains, fewer shards stay active, and every consumer claims on the same one or two
metadata records. With many consumer processes that shows up as `KEY_BUSY` and drained claims at the
end of every run. Magazine does not throttle this itself: answering `NOTHING_TO_FIRE` while data
exists would make callers that treat it as "empty" stop early. Pace consumption on the caller's
side instead - fewer consumers per magazine, a longer poll interval, or backing off on `KEY_BUSY`.
`Magazine.activeFireShardCount()` returns how many shards fire() currently considers active, from
the process-local cache with no storage call; poll more slowly when it is low.

### Choosing `shards` and `activeShardRefreshSeconds`

Shards spread records across Aerospike partitions and stop any single metadata record becoming a
hot key. They do **not** reduce fire-pointer contention — the claim is a guarded atomic increment
and cannot be lost — so a large shard count buys less than it used to.

Every shard widens the active-shard batch read:

```
discovery load ≈ magazines × shards ÷ activeShardRefreshSeconds   key reads/second
```

That cost is paid only while a magazine is being consumed; idle magazines refresh nothing. The
default of 8 shards at 8 seconds is ~1 key read/sec per active magazine. Raise `shards` if a
metadata record becomes hot; raise `activeShardRefreshSeconds` to cut discovery load.

## Internal constants

Not user-configurable. Defined in `com.phonepe.magazine.impl.aerospike.common.AerospikeConstants`.

| Constant | Value | Purpose |
|---|---|---|
| `MAX_RETRIES` | `3` | Default for `retry.maxAttempts`: attempts per storage call. Only transient failures (timeout, `KEY_BUSY`, overload, partition unavailable, node not reachable) are retried. |
| `RETRY_BASE_DELAY_MS` | `20` | Default for `retry.baseDelayMs`. Backoff doubles per retry, with full jitter. |
| `RETRY_MAX_DELAY_MS` | `200` | Default for `retry.maxDelayMs`: backoff cap. |
| `RETRYABLE_RESULT_CODES` | `9, 14, 18, 11, -8, -7` | Default for `retry.retryableResultCodes`. |
| `MAX_FIRE_HOLE_SKIPS` | `512` | Default for `maxFireHoleSkips`. |
| `DEFAULT_SHARDS` | `8` | Default for `shards`. |
| `DEFAULT_REFRESH` | `8` | Default for `activeShardRefreshSeconds`. |
| `DEFAULT_FIRE_HISTORY_WINDOW_SECONDS` | `300` | Default for `fireHistoryWindowSeconds`. |
| `DEFAULT_FIRE_HISTORY_ENTRIES` | `32` | Default for `fireHistoryEntries`. |
| `DEFAULT_MAX_ELEMENTS` | `1024` | Active-shard cache capacity, in magazines. |
| `SHARD_CONFIGURATION_TTL_SECONDS` | `157680000` (5 years) | TTL of the per-magazine shard configuration record. |
| `LEGACY_METADATA_SCHEMA_VERSION` | `0` | Pointers and counters in separate records. |
| `UNIFIED_METADATA_SCHEMA_VERSION` | `2` | Pointers and counters in one record. Used for all new magazines. |

## Retry behaviour

| Path | Attempts | Delay |
|---|---|---|
| Storage reads and writes | 5 | 10 ms fixed |
| Fire-pointer claim | **1** | — |
| `fire()` hole skips | up to `maxFireHoleSkips` | none |

The fire-pointer claim is deliberately never retried: it is a non-idempotent `add`, so a retry
after a timeout could double-advance the pointer and drop a record. See
[delivery semantics](delivery-semantics.md).

There is **no contention retry budget**. Concurrent consumers receive distinct pointers, so a
claim cannot be lost to another consumer and there is nothing to back off from.
