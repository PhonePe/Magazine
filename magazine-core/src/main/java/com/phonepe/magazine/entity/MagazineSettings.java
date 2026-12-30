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

package com.phonepe.magazine.entity;

import com.phonepe.magazine.exception.MagazineExceptions;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * How a magazine behaves, independent of the storage behind it.
 * <p>
 * {@code metadataMode} is creation-time: persisted with a new magazine and ignored for an
 * existing one. Every other setting applies at runtime and may change between restarts.
 */
@Data
@Builder(toBuilder = true)
@AllArgsConstructor
@NoArgsConstructor
public class MagazineSettings {

    public static final int DEFAULT_ACTIVE_SHARD_REFRESH_SECONDS = 8;
    public static final int DEFAULT_ACTIVE_SHARD_REFRESH_JITTER_PERCENT = 50;
    public static final int DEFAULT_MAX_FIRE_HOLE_SKIPS = 512;
    public static final long DEFAULT_IN_FLIGHT_WRITE_WAIT_MS = 1_000;
    public static final long MIN_IN_FLIGHT_WRITE_WAIT_MS = 10;
    public static final int DEFAULT_FIRE_HISTORY_WINDOW_SECONDS = 300;
    public static final int DEFAULT_FIRE_HISTORY_ENTRIES = 32;
    public static final int MAX_FIRE_HISTORY_ENTRIES = 128;

    @Builder.Default
    private MetadataMode metadataMode = MetadataMode.POINTERS_AND_COUNTERS;
    /**
     * Seconds between refreshes of the cached active-shard set: the main steady-state read-load
     * lever, roughly {@code shards / activeShardRefreshSeconds} key reads per second while consuming.
     */
    @Builder.Default
    private int activeShardRefreshSeconds = DEFAULT_ACTIVE_SHARD_REFRESH_SECONDS;
    /** Each refresh is spread uniformly over refresh ± this percent. 0..100. */
    @Builder.Default
    private int activeShardRefreshJitterPercent = DEFAULT_ACTIVE_SHARD_REFRESH_JITTER_PERCENT;
    /** Consecutive pointer holes fire() skips before giving up with {@code RETRIES_EXHAUSTED}. */
    @Builder.Default
    private int maxFireHoleSkips = DEFAULT_MAX_FIRE_HOLE_SKIPS;
    /** How long fire() waits for a claimed slot whose load may still be writing. At least 10 ms. */
    @Builder.Default
    private long inFlightWriteWaitMs = DEFAULT_IN_FLIGHT_WRITE_WAIT_MS;
    /** Meters go to the storage's registry when true, to a private empty one when false. */
    @Builder.Default
    private boolean metricsEnabled = true;
    /** Records delivery-time checkpoints for {@code firePointerBefore}. */
    @Builder.Default
    private boolean fireHistoryEnabled = false;
    /** Seconds covered by one checkpoint. */
    @Builder.Default
    private int fireHistoryWindowSeconds = DEFAULT_FIRE_HISTORY_WINDOW_SECONDS;
    /** Checkpoints retained per shard. 2..128. */
    @Builder.Default
    private int fireHistoryEntries = DEFAULT_FIRE_HISTORY_ENTRIES;

    public long fireHistoryWindowMillis() {
        return fireHistoryWindowSeconds * 1_000L;
    }

    public void validate() {
        if (maxFireHoleSkips < 1) {
            throw MagazineExceptions.invalidConfiguration("Max fire hole skips must be at least 1.");
        }
        if (inFlightWriteWaitMs < MIN_IN_FLIGHT_WRITE_WAIT_MS) {
            throw MagazineExceptions.invalidConfiguration(String.format(
                    "In-flight write wait must be at least %d ms.", MIN_IN_FLIGHT_WRITE_WAIT_MS));
        }
        if (activeShardRefreshJitterPercent < 0 || activeShardRefreshJitterPercent > 100) {
            throw MagazineExceptions.invalidConfiguration("Active shard refresh jitter must be 0 to 100 percent.");
        }
        if (activeShardRefreshSeconds < 1) {
            throw MagazineExceptions.invalidConfiguration("Active shard refresh seconds must be at least 1.");
        }
        if (fireHistoryEnabled) {
            validateFireHistory();
        }
    }

    private void validateFireHistory() {
        if (fireHistoryWindowSeconds < 1) {
            throw MagazineExceptions.invalidConfiguration("Fire history window seconds must be at least 1.");
        }
        if (fireHistoryEntries < 2 || fireHistoryEntries > MAX_FIRE_HISTORY_ENTRIES) {
            throw MagazineExceptions.invalidConfiguration(String.format(
                    "Fire history entries must be between 2 and %d.", MAX_FIRE_HISTORY_ENTRIES));
        }
    }
}
