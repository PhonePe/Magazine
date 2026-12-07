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

package com.phonepe.magazine.impl.aerospike.store;

import com.github.benmanes.caffeine.cache.LoadingCache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.phonepe.magazine.entity.MagazineContext;
import com.phonepe.magazine.exception.MagazineExceptions;
import com.phonepe.magazine.impl.aerospike.common.AerospikeConstants;
import com.phonepe.magazine.impl.aerospike.common.ErrorMessage;
import java.util.Arrays;
import java.util.Objects;
import java.util.OptionalInt;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import lombok.Value;

/**
 * Caches which shards currently hold data and picks one at random to fire from.
 * <p>
 * The cache is deliberately allowed to be stale: {@link #suppress} prunes a shard the caller has
 * just observed to be drained, which converges without waiting for the next refresh. Once every
 * shard is pruned the next call raises {@code NOTHING_TO_FIRE}, which is how an exhausted magazine
 * terminates the fire loop.
 * <p>
 * Each refresh is a batch read fanning out to every shard, so the discovery floor is
 * {@code magazines x shards / refreshSeconds} key reads per second. Refresh is triggered on access,
 * so idle magazines cost nothing. Each entry's refresh time is jittered so instances that loaded
 * together do not all refresh together; it is fixed at load, so pruning does not postpone it.
 * Refresh traffic is attributable through the {@code refresh_active_shards} operation tag on {@code magazine.aerospike.calls}; this class holds
 * no metrics of its own.
 */
public final class ActiveShardSelector {

    @Value
    private static class Entry {
        int[] shards;
        long refreshAtNanos;
    }

    private final LoadingCache<MagazineContext, Entry> cache;
    private final long refreshNanos;
    private final int jitterPercent;

    public ActiveShardSelector(final Function<MagazineContext, int[]> loader,
            final int refreshSeconds,
            final int jitterPercent) {
        this.refreshNanos = TimeUnit.SECONDS.toNanos(refreshSeconds);
        this.jitterPercent = jitterPercent;
        this.cache = Caffeine.newBuilder()
                .maximumSize(AerospikeConstants.DEFAULT_MAX_ELEMENTS)
                .build(context -> new Entry(loader.apply(context), nextRefreshAt()));
    }

    /**
     * @return a randomly chosen active shard, or null when the magazine is unsharded.
     * @throws com.phonepe.magazine.exception.MagazineException with {@code NOTHING_TO_FIRE} when
     *         no shard has data.
     */
    public Integer randomShardForFire(final MagazineContext context) {
        final Entry entry = cache.get(context);
        if (System.nanoTime() - entry.getRefreshAtNanos() >= 0) {
            cache.refresh(context);
        }
        final int[] activeShards = entry.getShards();
        if (activeShards.length == 0) {
            throw MagazineExceptions.nothingToFire(
                    String.format(ErrorMessage.NO_DATA_TO_FIRE, context.getMagazineIdentifier()));
        }
        return context.isUnsharded()
                ? null
                : activeShards[ThreadLocalRandom.current().nextInt(activeShards.length)];
    }

    /** Cached count only; never loads. Empty when the magazine is not cached. */
    public OptionalInt activeShardCount(final MagazineContext context) {
        final Entry entry = cache.getIfPresent(context);
        return entry == null ? OptionalInt.empty() : OptionalInt.of(entry.getShards().length);
    }

    /** Prune a shard the caller has just observed to be drained. No-op if not currently cached. */
    public void suppress(final MagazineContext context, final Integer shard) {
        final int target = Objects.isNull(shard) ? 0 : shard;
        cache.asMap().computeIfPresent(context, (key, entry) -> {
            final int[] activeShards = entry.getShards();
            final int[] remaining = new int[activeShards.length];
            int kept = 0;
            for (int activeShard : activeShards) {
                if (activeShard != target) {
                    remaining[kept++] = activeShard;
                }
            }
            return kept == activeShards.length
                    ? entry
                    : new Entry(Arrays.copyOf(remaining, kept), entry.getRefreshAtNanos());
        });
    }

    private long nextRefreshAt() {
        final long jitter = refreshNanos * jitterPercent / 100;
        final long offset = jitter == 0 ? 0 : ThreadLocalRandom.current().nextLong(-jitter, jitter + 1);
        return System.nanoTime() + refreshNanos + offset;
    }
}
