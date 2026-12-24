/**
 * Copyright (c) 2025 Original Author(s), PhonePe India Pvt. Ltd.
 * <p>
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 * <p>
 * http://www.apache.org/licenses/LICENSE-2.0
 * <p>
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.phonepe.magazine.impl.aerospike.common;

import com.aerospike.client.ResultCode;
import java.util.Set;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;

/**
 * Aerospike bin names, key fragments and tuning knobs.
 * <p>
 * Package-private on purpose: these describe the on-disk layout of the Aerospike backend. Exposing
 * them publicly - as the previous {@code common.Constants} did - would freeze bin names as API on
 * the first release and let callers depend on storage internals.
 */
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class AerospikeConstants {

    // --- bins -------------------------------------------------------------------------------
    public static final String DATA = "data";
    public static final String HOLE = "hole";
    public static final String ATTRIBUTES = "attrs";
    public static final String CLAIM_TOKEN = "t";
    public static final String LOAD_COUNTER = "LOAD_COUNTER";
    public static final String FIRE_COUNTER = "FIRE_COUNTER";
    public static final String LOAD_POINTER = "LOAD_POINTER";
    public static final String FIRE_POINTER = "FIRE_POINTER";
    public static final String METADATA_SCHEMA_VERSION = "META_VERSION";
    public static final String CREATED_AT = "CREATED_AT";
    public static final String SHARDS_BIN = "SHARDS";
    public static final String SETTINGS_BIN = "SETTINGS";
    public static final String METADATA_MODE_SETTING = "mm";
    /**
     * Delivery-time checkpoints: key-ordered map of {@code -label -> fire pointer}, label being the
     * observation window's end. Negated keys sort newest-first, so eviction is one index range.
     */
    public static final String FIRE_HISTORY = "FIRE_HISTORY";

    /**
     * Bins to project on metadata batch reads. Metadata records are read {@code shards}-wide on
     * every active-shard refresh, so projecting keeps that fan-out from carrying bins nobody reads.
     * {@link #FIRE_HISTORY} is deliberately absent: only {@code firePointerBefore} consults it.
     */
    @Getter
    private static final String[] metadataBins = {
            LOAD_POINTER, FIRE_POINTER, LOAD_COUNTER, FIRE_COUNTER};

    /** Bins to project when reading delivery-time checkpoints. */
    @Getter
    private static final String[] fireHistoryBins = {FIRE_POINTER, FIRE_HISTORY};

    /** Bins to project on data reads - the payload is the only bin any caller consumes. */
    @Getter
    private static final String[] dataBins = {DATA, ATTRIBUTES};

    // --- key suffixes -----------------------------------------------------------------------
    public static final String KEY_DELIMITER = "_";
    /** Unified schema: pointers and counters share one record. */
    public static final String METADATA = "METADATA";
    /** Legacy schema: pointers and counters live in separate records. */
    public static final String POINTERS = "POINTERS";
    public static final String COUNTERS = "COUNTERS";

    // --- metadata schema versions -----------------------------------------------------------
    public static final int LEGACY_METADATA_SCHEMA_VERSION = 0;
    public static final int UNIFIED_METADATA_SCHEMA_VERSION = 2;

    // --- deduplication ----------------------------------------------------------------------
    /**
     * Deduplication keys its marker record on the payload's toString(), which is only stable and
     * collision-free for these value types.
     */
    public static final Set<Class<?>> DEDUPABLE_CLASSES = Set.of(String.class, Long.class, Integer.class);

    // --- retry / backoff --------------------------------------------------------------------
    public static final int MAX_RETRIES = 3;
    public static final long RETRY_BASE_DELAY_MS = 20;
    public static final long RETRY_MAX_DELAY_MS = 200;
    /** Failures that can clear by themselves: timeout, hot key, overload, migration, node unreachable. */
    public static final Set<Integer> RETRYABLE_RESULT_CODES = Set.of(ResultCode.TIMEOUT, ResultCode.KEY_BUSY,
            ResultCode.DEVICE_OVERLOAD, ResultCode.PARTITION_UNAVAILABLE, ResultCode.SERVER_NOT_AVAILABLE,
            ResultCode.NO_MORE_CONNECTIONS);
    /**
     * Bounds consecutive pointer holes skipped by fire(); each skip IS forward progress.
     * <p>
     * There is deliberately no companion contention budget. The fire pointer is claimed by a
     * single guarded atomic increment, so distinct callers always receive distinct pointers and
     * a claim can never be lost to a competing consumer.
     */
    public static final int MAX_FIRE_HOLE_SKIPS = 512;
    public static final long IN_FLIGHT_WRITE_WAIT_MS = 1_000;
    public static final long MIN_IN_FLIGHT_WRITE_WAIT_MS = 10;
    public static final long IN_FLIGHT_WRITE_MAX_POLL_MS = 100;

    // --- active shard cache -----------------------------------------------------------------
    /**
     * Seconds between active-shard cache refreshes. Each refresh is a batch read fanning out to
     * every shard of the magazine, so the steady-state discovery cost is
     * {@code magazines x shards / refresh} key reads per second.
     */
    public static final int DEFAULT_REFRESH = 8;
    public static final int DEFAULT_REFRESH_JITTER_PERCENT = 50;
    public static final int DEFAULT_MAX_ELEMENTS = 1024;

    /**
     * Shard count applied when creating a magazine that does not yet exist.
     * <p>
     * Shards exist to spread load across Aerospike partitions and to keep any single metadata
     * record from becoming a hot key. They no longer serve to dilute fire-pointer contention -
     * the guarded atomic claim removed that - so this default was reduced from 64, which made
     * active-shard discovery eight times more expensive than the hot-key protection required.
     */
    public static final int DEFAULT_SHARDS = 8;

    public static final int SHARD_CONFIGURATION_TTL_SECONDS = 5 * 365 * 24 * 60 * 60;

    // --- fire history -----------------------------------------------------------------------
    public static final int DEFAULT_FIRE_HISTORY_WINDOW_SECONDS = 300;
    /** Small on purpose: the map rides the pointer record, and every claim rewrites that record. */
    public static final int DEFAULT_FIRE_HISTORY_ENTRIES = 32;
    public static final int MAX_FIRE_HISTORY_ENTRIES = 128;
}
