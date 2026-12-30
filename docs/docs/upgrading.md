# Upgrading to 2.0

Magazine 2.0 is a deliberate breaking release. This page lists everything you have to change.

## 1. Artifact coordinates

```xml
<!-- 1.x -->
<dependency>
  <groupId>com.phonepe</groupId>
  <artifactId>magazine</artifactId>
</dependency>

<!-- 2.0 -->
<dependency>
  <groupId>com.phonepe</groupId>
  <artifactId>magazine-core</artifactId>
</dependency>
```

`com.phonepe:magazine` is now the aggregator POM, not the library.

## 2. Moved packages

The `common`, `scope` and `util` packages are gone, and `StorageType` left `core`.
Update imports:

| 1.x | 2.0 |
|---|---|
| `com.phonepe.magazine.scope.MagazineScope` | `com.phonepe.magazine.entity.MagazineScope` |
| `com.phonepe.magazine.common.MagazineData` | `com.phonepe.magazine.entity.MagazineData` |
| `com.phonepe.magazine.common.MetaData` | `com.phonepe.magazine.entity.MetaData` |
| `com.phonepe.magazine.core.StorageType` | `com.phonepe.magazine.entity.StorageType` |
| `com.phonepe.magazine.common.Constants` | `com.phonepe.magazine.impl.aerospike.common.AerospikeConstants` |
| `com.phonepe.magazine.util.ErrorMessage` | `com.phonepe.magazine.impl.aerospike.common.ErrorMessage` |

`AerospikeConstants` and `ErrorMessage` describe the Aerospike layout. Treat them as internal.

## 3. Removed types and members

| Removed | Replacement |
|---|---|
| `StorageTypeVisitor` | None. Dispatch goes through `BaseMagazineStorage` polymorphism; `StorageType` is a plain value enum. |
| `MagazineData.createAerospikeKey()` | None. Key construction moved into the backend, which needs the `MagazineContext`. |
| `ErrorCode.ACTION_DENIED_PARALLEL_ATTEMPT` | None. Concurrent duplicate loads now return `true` like any other suppressed duplicate. |
| `AerospikeStorageConfig.maxFireContentionAttempts` | None. Contention was eliminated, not tuned. |
| `CommonUtils.resolveLockLevel()` | None. It returned a DLM `LockLevel`, and the DLM is gone. |
| `CommonUtils.validateMagazineScope()` | None. `BaseMagazineStorage` validates scope at construction. |
| `CommonUtils` set-name resolution | `AerospikeNaming.resolveSetName(...)`, which is internal. The storage resolves set names itself. |
| `AerospikeRetryerFactory` | None. Retrying is internal to the Aerospike backend. |

`MagazineScope.Visitor` is unchanged and still supported.

## 4. Storage SPI changed

Only relevant if you implement `BaseMagazineStorage` yourself.

- `initialize(String)` now returns a **`MagazineContext`** instead of `void`. It is called once per
  `Magazine` and must resolve the persisted configuration.
- Every other SPI method takes a `MagazineContext` as its first parameter.
- The constructor **no longer takes `shards`**. Shard count is a per-magazine property carried on
  the context, not a property of the storage.

```java
// 2.0
protected BaseMagazineStorage(StorageType type, int recordTtl, int metaDataTtl,
                              String farmId, boolean enableDeDupe, String clientId,
                              MagazineScope scope)
```

## 5. Behaviour changes

### Shard count is no longer rewritten at boot

Previously, opening a magazine with a different `shards` value could rewrite persisted state. Now
the **persisted count is authoritative** and your config is only a creation default. Set
`allowShardIncrease=true` to widen an existing magazine.

The upside: one storage instance can now serve magazines with differing shard counts, which used
to fail application startup.

`shards` default dropped from **64 to 8**. Existing magazines are unaffected — their persisted
count wins. New magazines get 8 unless you say otherwise.

### `fire()` is documented at-most-once

The guarantee has not changed, but it was never written down. Read
[delivery semantics](concepts/delivery-semantics.md) before relying on it.

### `RETRIES_EXHAUSTED` and `NOTHING_TO_FIRE` are distinct

A consumer loop that treats only `NOTHING_TO_FIRE` as "queue empty" is correct. One that treats
`RETRIES_EXHAUSTED` the same way will silently stop consuming a queue that still has data.

### Deduplication no longer uses a distributed lock

The DLM dependency was removed outright, along with its transitive graph
(`hbase-shaded-client`, `log4j` 1.2.17, `junit` 4.12 at compile scope, and a Jackson downgrade). If
you were relying on those coming in transitively, declare them yourself.

A concurrent duplicate load now returns `true` rather than throwing.

### Guava is gone

`guava-retrying` was replaced with an in-house retry loop, so Guava is no longer on the compile
classpath. Declare it directly if you depended on it transitively.

## 6. Dropwizard bundle

- **Wire format**: counters and pointers are now plain JSON numbers. They used to be strings.
- `PeekedData` gained a `type` field carrying the payload's simple class name.
- **Totals no longer sum pointers.** Summing per-shard monotonic sequences is meaningless; totals
  report pointers as `0` and per-shard values are shown individually.
- **Peek is now access-controlled** and fails closed. Register authentication that populates a
  `SecurityContext` and grants the `magazine_peek` role. See
  [the bundle guide](dropwizard-bundle.md).

## 7. New, optional

- **Metrics** — Micrometer meters, published to the global registry by default (the Dropwizard
  bundle attaches a backend for you, so there is nothing to wire). See
  [metrics](concepts/metrics.md).
- `activeShardRefreshSeconds` — tune shard-discovery read load.
- `metadataCacheSeconds` on the bundle — throttle dashboard fan-out.
- **`Magazine.deleteAll(Collection<MagazineData<T>>)`** — retire a whole batch in one round trip.
  Optional for callers; **mandatory for anyone implementing `BaseMagazineStorage`**, see section 4.

## Upgrading to 2.2

### 2.2.0

Everything below is new since 2.1.0.

#### Behaviour settings moved to `MagazineSettings`

**Breaking: behaviour settings moved from `AerospikeStorageConfig` to `MagazineSettings`**
(`AerospikeStorageConfig.settings`). Storage settings (namespace, set names, TTLs, shards,
`durableDelete`, `retry`) stay where they are. Defaults are unchanged.

| Before (`AerospikeStorageConfig`) | After (`AerospikeStorageConfig.settings`) |
|---|---|
| `.activeShardRefreshSeconds(n)` | `.settings(MagazineSettings.builder().activeShardRefreshSeconds(n)...)` |
| `.activeShardRefreshJitterPercent(n)` | `MagazineSettings.activeShardRefreshJitterPercent` |
| `.maxFireHoleSkips(n)` | `MagazineSettings.maxFireHoleSkips` |
| `.inFlightWriteWaitMs(n)` | `MagazineSettings.inFlightWriteWaitMs` |
| `.metricsEnabled(b)` | `MagazineSettings.metricsEnabled` |
| `.fireHistoryEnabled(b)` / `.fireHistoryWindowSeconds(n)` / `.fireHistoryEntries(n)` | `MagazineSettings.fireHistoryEnabled` / `fireHistoryWindowSeconds` / `fireHistoryEntries` |
| `config.fireHistoryWindowMillis()` | `config.getSettings().fireHistoryWindowMillis()` |

`metadataMode` remains creation-time (persisted with a new magazine); the other settings apply at
runtime. `MagazineContext.getSettings()` now carries this storage's runtime settings with the
magazine's persisted `metadataMode`. The matching defaults moved from `AerospikeConstants` to
`MagazineSettings` (e.g. `AerospikeConstants.DEFAULT_REFRESH` is now
`MagazineSettings.DEFAULT_ACTIVE_SHARD_REFRESH_SECONDS`).

#### Durable deletes, attributes, never-expiring TTLs

**Behaviour change: durable deletes are on by default.** `AerospikeStorageConfig.durableDelete`
defaults to `true`. **Community Edition users must set `durableDelete(false)`**: CE rejects durable
deletes, so every delete would fail. On Enterprise Edition, size storage for tombstones.

API changes (only if you build these types yourself):

- `BaseMagazineStorage.load` and `reload` take a third `MagazineAttributes` argument (may be `null`);
  implementations must add it. `Magazine.load(T)` / `reload(T)` are unchanged for callers.
- `MagazineData`'s all-args constructor takes a fifth `attributes` argument (pass `null`).

New, opt-in:

- **Attributes:** `Magazine.load(T, MagazineAttributes)` / `reload(T, MagazineAttributes)` store
  typed metadata in an `attrs` bin, returned on `MagazineData.getAttributes()`. Older versions
  ignore the bin.
- **Never-expiring TTLs:** `metaDataTtl = -1`, and `recordTtl = -1` together with it
  (`BaseMagazineStorage.NEVER_EXPIRE`).
- Batch delete failures now carry the Aerospike result code as the cause.

## Upgrading to 2.1

### 2.1.0

API changes (only if you build these types yourself):

- `MagazineContext` has one constructor: `(magazineIdentifier, storageSchemaVersion, shards, MagazineSettings)`.
- `BaseMagazineStorage` has a new abstract `activeFireShardCount(MagazineContext)`; implementations must add it.

Behaviour changes with the defaults:

- **Retries.** Only transient result codes are retried (timeout, `KEY_BUSY`, device overload,
  partition unavailable, server not available, no more connections), 3 attempts with jittered
  exponential backoff from 20 ms to 200 ms. Other failures fail at once as `RETRIES_EXHAUSTED`
  (previously 5 attempts, fixed 10 ms, every code). Configure with `retry`.
- **Dedupe marker writes are retried.** A retried write that had already landed is recognised by
  the random claim token in its single bin (`t`, replacing `modified_at`), so it is not reported as
  a duplicate.
- **In-flight writes are no longer skipped.** A failed data write leaves a hole marker; `fire()`
  skips markers at once and waits up to `inFlightWriteWaitMs` (default 1000) for a claimed slot
  that has neither data nor a marker.
- **Shard refresh** defaults to 8 s with ±50 % jitter (4 to 12 s); marking a shard drained no longer
  postpones the refresh.

New, opt-in:

- `settings.metadataMode: POINTERS_ONLY` for new magazines: no load/fire counters are written or
  stored, so one metadata write per load and fire. `getMetaData` reports counters equal to the
  pointers. Persisted with the magazine; existing magazines keep their mode. **Upgrade every
  process first**: an older version never sees such a magazine's shards as active.
- `Magazine.activeFireShardCount()`: cached count of shards `fire()` considers active, for pacing
  consumers. No storage call.

## Upgrading within 2.0

### 2.0.2

No API changes. Behaviour that can show up on dashboards and alerts:

- **Fire history writes far less.** Checkpoints are written in one batch per magazine, only for shards
  whose fire pointer moved, and normally by one process per window. `write_fire_history` now counts
  batch calls, so expect a large drop. Batch writes need Aerospike server 6.0 or later, which batch
  deletes already required.
- **Checkpoints are labelled with the end of their window**, not the start, so a label is never
  earlier than the observation. `firePointerBefore` therefore answers about one window later than
  before. Entries written by 2.0.1 keep their window-start labels and remain readable; a mixed
  deployment during a rolling upgrade is safe.
- **Meters are registered on first use.** An operation or outcome that never happened has no meter;
  rates and sums read it as zero, but an alert that expects the series to exist needs a default.

## Checklist

1. Change the artifact to `magazine-core`.
2. Fix `scope`, `common` and `util` imports, and `core.StorageType`.
3. Remove references to `StorageTypeVisitor`, `CommonUtils`, `AerospikeRetryerFactory`,
   `createAerospikeKey()`, `ACTION_DENIED_PARALLEL_ATTEMPT` and `maxFireContentionAttempts`.
4. Handle `RETRIES_EXHAUSTED` separately from `NOTHING_TO_FIRE`.
5. Register auth for peek, or accept it returning 403.
6. Update anything parsing the dashboard JSON for numbers-as-strings.
7. Declare Guava or DLM directly if you were getting them transitively.
8. If you implement `BaseMagazineStorage`, implement the new abstract `deleteAll`.
