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

package com.phonepe.magazine.core;

import com.phonepe.magazine.entity.FireCheckpoint;
import com.phonepe.magazine.entity.MagazineAttributes;
import com.phonepe.magazine.entity.MagazineContext;
import com.phonepe.magazine.entity.MagazineData;
import com.phonepe.magazine.entity.MagazineScope;
import com.phonepe.magazine.entity.MetaData;
import com.phonepe.magazine.entity.StorageType;
import com.phonepe.magazine.exception.ErrorCode;
import com.phonepe.magazine.exception.MagazineExceptions;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.Objects;
import java.util.Set;
import lombok.EqualsAndHashCode;
import lombok.Getter;

/**
 * Service provider interface for Magazine storage backends.
 * <p>
 * Implementations own persistence, sharding layout and metadata schema. A single storage instance
 * may serve many magazines, so no per-magazine state may be held on the storage itself - it is
 * resolved once by {@link #initialize(String)} into a {@link MagazineContext} which the caller
 * threads through every subsequent operation.
 */
@Getter
@EqualsAndHashCode
public abstract class BaseMagazineStorage<T> {

    /** Never-expiring TTL. A never-expiring record TTL requires a never-expiring metadata TTL. */
    public static final int NEVER_EXPIRE = -1;

    private final StorageType type;
    private final int recordTtl;
    private final int metaDataTtl;
    private final boolean enableDeDupe;
    private final String farmId;
    private final String clientId;
    private final MagazineScope scope;

    protected BaseMagazineStorage(
            final StorageType type,
            final int recordTtl,
            final int metaDataTtl,
            final String farmId,
            final boolean enableDeDupe,
            final String clientId,
            final MagazineScope scope) {
        validate(type, recordTtl, metaDataTtl, farmId, clientId, scope);
        this.type = type;
        this.recordTtl = recordTtl;
        this.metaDataTtl = metaDataTtl;
        this.enableDeDupe = enableDeDupe;
        this.farmId = farmId;
        this.clientId = clientId;
        this.scope = scope;
    }

    /**
     * Resolve, and create if absent, the persisted configuration for a magazine.
     * <p>
     * Called exactly once per {@link com.phonepe.magazine.Magazine} instance at construction time.
     * Implementations must reconcile the requested configuration with what is already persisted -
     * in particular the shard count and metadata schema version - and fail loudly on any
     * incompatible change rather than silently rewriting persisted state.
     *
     * @param magazineIdentifier The magazine to resolve.
     * @return The resolved context for all subsequent operations on this magazine.
     */
    public abstract MagazineContext initialize(final String magazineIdentifier);

    /**
     * Load data into the specified magazine.
     *
     * @param context The magazine operation context.
     * @param data The data to be loaded.
     * @param attributes Stored alongside the data; may be null.
     * @return True if the data was successfully loaded, false otherwise.
     */
    public abstract boolean load(
            final MagazineContext context,
            final T data,
            final MagazineAttributes attributes
    );

    /**
     * Reload data into the specified magazine. This won't increase the load counter as the data was already loaded,
     * but load pointer will be incremented as the data will appended at the end.
     *
     * @param context The magazine operation context.
     * @param data The data to be reloaded.
     * @param attributes Stored alongside the data; may be null.
     * @return True if the data was successfully reloaded, false otherwise.
     */
    public abstract boolean reload(
            final MagazineContext context,
            final T data,
            final MagazineAttributes attributes
    );

    /**
     * Fire and retrieve data from the specified magazine.
     *
     * @param context The magazine operation context.
     * @return The MagazineData containing the fired data.
     */
    public abstract MagazineData<T> fire(final MagazineContext context);

    /**
     * Number of shards fire() currently considers to hold data, from this process's active-shard
     * cache. No storage call: the value may be up to one refresh interval stale, and shards fire()
     * found drained since the last refresh are already excluded. Meant for pacing consumers - for
     * example, poll more slowly when few fire shards remain, since every consumer then claims on
     * the same few records. It is not a depth: use getMetaData() for counts.
     *
     * @param context The magazine operation context.
     * @return the active fire shard count, or empty when nothing is cached for this magazine.
     */
    public abstract OptionalInt activeFireShardCount(final MagazineContext context);

    /**
     * Retrieve metadata of the specified magazine i.e the number of loaded or fired, pointers and counters.
     *
     * @param context The magazine operation context.
     * @return A map containing metadata information.
     */
    public abstract Map<String, MetaData> getMetaData(final MagazineContext context);

    /**
     * Delete the provided MagazineData from the magazine.
     *
     * @param context The magazine operation context.
     * @param magazineData The MagazineData to be deleted.
     */
    public abstract void delete(final MagazineContext context, final MagazineData<T> magazineData);

    /**
     * Delete a batch of records that have all been handled.
     *
     * @param context The magazine operation context.
     * @param magazineData The records to delete. An empty collection is a no-op.
     */
    public abstract void deleteAll(final MagazineContext context, final Collection<MagazineData<T>> magazineData);

    /**
     * Peek data from specific shards and pointers within the magazine.
     *
     * @param context The magazine operation context.
     * @param shardPointersMap A map where keys are shard identifiers and values are sets of pointers to peek from.
     * @return A set of MagazineData containing the peeked data.
     */
    public abstract Set<MagazineData<T>> peek(
            final MagazineContext context,
            final Map<Integer, Set<Long>> shardPointersMap
    );

    /**
     * Where each shard's fire pointer stood at a given moment.
     * <p>
     * Optional. Backends that cannot answer must raise {@code NOT_ENABLED} rather than guess.
     *
     * @param context The magazine operation context.
     * @param instant The moment to report on.
     * @return shard id to checkpoint, keyed as {@link #getMetaData} is. A shard is absent when
     *         nothing is known about it that far back, which is normal for a young magazine.
     */
    public abstract Map<String, FireCheckpoint> firePointerBefore(
            final MagazineContext context,
            final Instant instant
    );

    /**
     * Every retained checkpoint, newest first. A pure read: unlike {@link #firePointerBefore} it
     * records nothing.
     * <p>
     * Optional. Backends that cannot answer must raise {@code NOT_ENABLED} rather than guess.
     *
     * @param context The magazine operation context.
     * @return shard id to its checkpoints, newest first, keyed as {@link #getMetaData} is.
     */
    public abstract Map<String, List<FireCheckpoint>> fireHistory(final MagazineContext context);

    private static void validate(final StorageType type,
            final int recordTtl,
            final int metaDataTtl,
            final String farmId,
            final String clientId,
            final MagazineScope scope) {
        if (Objects.isNull(type)) {
            throw MagazineExceptions.invalidConfiguration("Storage type is required.");
        }
        if (recordTtl <= 0 && recordTtl != NEVER_EXPIRE) {
            throw MagazineExceptions.invalidConfiguration("Record TTL must be positive, or -1 to never expire.");
        }
        // Metadata must outlive data: fire() reads the metadata record to locate the next data
        // record, so metadata expiring first would make live data unreachable and indistinguishable
        // from an uninitialised magazine.
        if (metaDataTtl != NEVER_EXPIRE && (recordTtl == NEVER_EXPIRE || metaDataTtl <= recordTtl)) {
            throw MagazineExceptions.invalidConfiguration(
                    "Metadata TTL must be greater than record TTL, or -1 to never expire.");
        }
        if (Objects.isNull(farmId) || farmId.isBlank()) {
            throw MagazineExceptions.invalidConfiguration("Farm ID is required.");
        }
        if (Objects.isNull(clientId) || clientId.isBlank()) {
            throw MagazineExceptions.invalidConfiguration("Client ID is required.");
        }
        if (Objects.isNull(scope)) {
            throw MagazineExceptions.invalidConfiguration("Magazine scope is required.");
        }
        if (scope == MagazineScope.GLOBAL) {
            throw MagazineExceptions.of(ErrorCode.NOT_IMPLEMENTED, "Global scope is not implemented.");
        }
    }

}
