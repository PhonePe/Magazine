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

package com.phonepe.magazine;

import com.phonepe.magazine.core.BaseMagazineStorage;
import com.phonepe.magazine.entity.FireCheckpoint;
import com.phonepe.magazine.entity.MagazineContext;
import com.phonepe.magazine.entity.MagazineAttributes;
import com.phonepe.magazine.entity.MagazineData;
import com.phonepe.magazine.entity.MetaData;
import com.phonepe.magazine.exception.MagazineExceptions;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.Objects;
import java.util.Set;
import lombok.AccessLevel;
import lombok.Builder;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.ToString;

@Getter
@EqualsAndHashCode(of = "magazineIdentifier")
@ToString(of = {"magazineIdentifier", "context"})
public class Magazine<T> {

    @Getter(AccessLevel.NONE)
    private final BaseMagazineStorage<T> baseMagazineStorage;
    private final String magazineIdentifier;
    @Getter(AccessLevel.NONE)
    private final MagazineContext context;

    @Builder
    public Magazine(final BaseMagazineStorage<T> baseMagazineStorage,
            final String magazineIdentifier) {
        if (Objects.isNull(baseMagazineStorage)) {
            throw MagazineExceptions.invalidConfiguration("Magazine storage is required.");
        }
        if (Objects.isNull(magazineIdentifier) || magazineIdentifier.isBlank()) {
            throw MagazineExceptions.invalidConfiguration("Magazine identifier is required.");
        }
        this.magazineIdentifier = magazineIdentifier;
        this.baseMagazineStorage = baseMagazineStorage;
        this.context = baseMagazineStorage.initialize(magazineIdentifier);
    }

    /**
     * Load data into the specified magazine.
     *
     * @param data The data to be loaded.
     * @return True if the data was successfully loaded, false otherwise.
     */
    public boolean load(final T data) {
        return load(data, null);
    }

    /** Loads data with attributes stored alongside it and returned by {@link #fire()} and {@link #peek}. */
    public boolean load(final T data, final MagazineAttributes attributes) {
        return baseMagazineStorage.load(context, data, attributes);
    }

    /**
     * Reload data into the specified magazine. This won't increase the load counter as the data was already loaded,
     * but load pointer will be incremented as the data will appended at the end.
     *
     * @param data The data to be reloaded.
     * @return True if the data was successfully reloaded, false otherwise.
     */
    public boolean reload(final T data) {
        return reload(data, null);
    }

    /** Reloads data with attributes; see {@link #reload(Object)}. */
    public boolean reload(final T data, final MagazineAttributes attributes) {
        return baseMagazineStorage.reload(context, data, attributes);
    }

    /**
     * Fire and retrieve data from the specified magazine.
     * <p>
     * Delivery is <strong>at-most-once</strong>. A record is claimed by an atomic compare-and-set
     * on the fire pointer; if the client times out after the server has applied that claim, the
     * pointer has advanced and the record will never be delivered. Callers that cannot tolerate
     * this must persist their own idempotency record before acting on the result.
     *
     * @return The MagazineData containing the fired data.
     */
    public MagazineData<T> fire() {
        return baseMagazineStorage.fire(context);
    }

    /**
     * Delete the provided MagazineData from the magazine.
     *
     * @param magazineData The MagazineData to be deleted.
     */
    public void delete(final MagazineData<T> magazineData) {
        baseMagazineStorage.delete(context, magazineData);
    }

    /**
     * Delete a batch of records that have all been handled, in one round trip where the backend
     * supports it.
     *
     * @param magazineData The MagazineData records to be deleted. Empty is a no-op.
     * @throws com.phonepe.magazine.exception.MagazineException with {@code INVALID_CONFIGURATION}
     *         if any record belongs to a different magazine. The batch is validated before any of
     *         it is deleted.
     */
    public void deleteAll(final Collection<MagazineData<T>> magazineData) {
        baseMagazineStorage.deleteAll(context, magazineData);
    }

    /**
     * Number of shards fire() currently considers to hold data, from this process's active-shard
     * cache. No storage call: the value may be up to one refresh interval stale, and shards fire()
     * found drained since the last refresh are already excluded. Meant for pacing consumers - for
     * example, poll more slowly when few fire shards remain, since every consumer then claims on
     * the same few records. It is not a depth: use getMetaData() for counts.
     *
     * @return the active fire shard count, or empty when this process has not fired from the
     *         magazine yet (nothing cached).
     */
    public OptionalInt activeFireShardCount() {
        return baseMagazineStorage.activeFireShardCount(context);
    }

    /**
     * Retrieve metadata of the specified magazine i.e the number of loaded or fired, pointers and counters.
     *
     * @return A map containing metadata information.
     */
    public Map<String, MetaData> getMetaData() {
        return baseMagazineStorage.getMetaData(context);
    }

    /**
     * Return this magazine's persisted shard count without exposing storage operations.
     *
     * @return the number of shards in this magazine.
     */
    public int getShards() {
        return context.getShards();
    }

    /**
     * Where each shard's fire pointer stood at {@code instant}.
     * <p>
     * Slots are claimed in order, so one number per shard answers "which slots had been handed out
     * by then". Every slot at or below a shard's returned pointer
     * was claimed at or before {@code instant}.
     * <p>
     * Requires {@code fireHistoryEnabled} on the storage configuration.
     *
     * @param instant The moment to report on.
     * @return shard id to checkpoint, keyed as {@link #getMetaData()} is. A shard is absent when no
     *         checkpoint reaches back that far yet, which is normal for a young magazine and means
     *         the caller should do nothing this round rather than assume the shard is empty.
     * @throws com.phonepe.magazine.exception.MagazineException {@code NOT_ENABLED} when fire
     *         history is disabled; {@code INVALID_REQUEST} when history was retained but has
     *         already been evicted past {@code instant}, which means the configured window is too
     *         narrow for the age being asked about.
     */
    public Map<String, FireCheckpoint> firePointerBefore(final Instant instant) {
        return baseMagazineStorage.firePointerBefore(context, instant);
    }

    /**
     * Every checkpoint currently retained, newest first.
     *
     * @return shard id to its checkpoints, newest first, keyed as {@link #getMetaData()} is. A
     *         shard is absent when it has never recorded one.
     * @throws com.phonepe.magazine.exception.MagazineException {@code NOT_ENABLED} when fire
     *         history is disabled.
     */
    public Map<String, List<FireCheckpoint>> fireHistory() {
        return baseMagazineStorage.fireHistory(context);
    }

    /**
     * Peek data from specific shards and pointers within the magazine.
     *
     * @param shardPointersMap A map where keys are shard identifiers and values are sets of pointers to peek from.
     * @return A set of MagazineData containing the peeked data.
     */
    public Set<MagazineData<T>> peek(final Map<Integer, Set<Long>> shardPointersMap) {
        return baseMagazineStorage.peek(context, shardPointersMap);
    }

}
