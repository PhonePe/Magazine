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

import com.aerospike.client.BatchRead;
import com.aerospike.client.AerospikeException;
import com.aerospike.client.BatchRecord;
import com.aerospike.client.BatchResults;
import com.aerospike.client.Bin;
import com.aerospike.client.IAerospikeClient;
import com.aerospike.client.Key;
import com.aerospike.client.Record;
import com.aerospike.client.ResultCode;
import com.aerospike.client.policy.BatchDeletePolicy;
import com.aerospike.client.policy.BatchPolicy;
import com.aerospike.client.policy.RecordExistsAction;
import com.aerospike.client.policy.WritePolicy;
import com.phonepe.magazine.entity.MagazineAttributes;
import com.phonepe.magazine.entity.MagazineContext;
import com.phonepe.magazine.entity.MagazineData;
import com.phonepe.magazine.exception.MagazineExceptions;
import com.phonepe.magazine.impl.aerospike.common.AerospikeConstants;
import com.phonepe.magazine.impl.aerospike.common.AerospikeNaming;
import com.phonepe.magazine.impl.aerospike.common.AerospikePolicies;
import com.phonepe.magazine.impl.aerospike.common.AerospikeRetryer;
import com.phonepe.magazine.impl.aerospike.common.ErrorMessage;
import com.phonepe.magazine.metrics.MagazineMetrics;
import com.phonepe.magazine.metrics.StorageOperation;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import lombok.extern.slf4j.Slf4j;

/**
 * Reads and writes the payload records themselves, keyed by {@code <magazine>[_SHARD_<n>]_<pointer>}.
 * <p>
 * Records carry only the payload (or, for a failed write, a hole marker). Data keys embed the
 * pointer, so unlike
 * metadata keys they cannot be precomputed.
 */
@Slf4j
public final class MagazineDataStore<T> {

    private final IAerospikeClient client;
    private final AerospikeRetryer retryerFactory;
    private final MagazineMetrics metrics;
    private final String namespace;
    private final String dataSetName;
    private final Class<T> clazz;
    private final WritePolicy writePolicy;
    private final WritePolicy holePolicy;
    private final WritePolicy deletePolicy;
    private final BatchPolicy batchPolicy;
    private final BatchDeletePolicy batchDeletePolicy;

    public MagazineDataStore(final IAerospikeClient client,
            final AerospikeRetryer retryerFactory,
            final MagazineMetrics metrics,
            final String namespace,
            final String dataSetName,
            final int recordTtl,
            final boolean durableDelete,
            final Class<T> clazz) {
        this.client = client;
        this.retryerFactory = retryerFactory;
        this.metrics = metrics;
        this.namespace = namespace;
        this.dataSetName = dataSetName;
        this.clazz = clazz;

        this.writePolicy = AerospikePolicies.writePolicy(client);
        this.writePolicy.expiration = recordTtl;
        this.writePolicy.sendKey = true;
        this.holePolicy = AerospikePolicies.writePolicy(client);
        this.holePolicy.expiration = recordTtl;
        this.holePolicy.recordExistsAction = RecordExistsAction.CREATE_ONLY;
        this.deletePolicy = AerospikePolicies.writePolicy(client);
        this.batchPolicy = AerospikePolicies.batchPolicy(client);
        this.batchDeletePolicy = AerospikePolicies.batchDeletePolicy(client);
        this.deletePolicy.durableDelete = durableDelete;
        this.batchDeletePolicy.durableDelete = durableDelete;
    }

    public boolean write(final MagazineContext context,
            final Integer shard,
            final long pointer,
            final T data,
            final MagazineAttributes attributes) {
        final Key key = dataKey(context, shard, pointer);
        final Bin[] bins = Objects.isNull(attributes) || attributes.isEmpty()
                ? new Bin[]{new Bin(AerospikeConstants.DATA, data)}
                : new Bin[]{new Bin(AerospikeConstants.DATA, data),
                        new Bin(AerospikeConstants.ATTRIBUTES, attributes.toStorageMap())};
        return retryerFactory.call(() -> {
            metrics.aerospikeCall(context.getMagazineIdentifier(), StorageOperation.WRITE_DATA);
            client.put(writePolicy, key, bins);
            return true;
        });
    }

    /**
     * Best effort: marks a slot whose data write failed, so fire() skips it without waiting.
     * Create-only, so a data write that did land wins over the marker.
     */
    public void markHole(final MagazineContext context, final Integer shard, final long pointer) {
        final Key key = dataKey(context, shard, pointer);
        try {
            retryerFactory.call(() -> {
                metrics.aerospikeCall(context.getMagazineIdentifier(), StorageOperation.WRITE_HOLE_MARKER);
                client.put(holePolicy, key, new Bin(AerospikeConstants.HOLE, 1));
                return true;
            });
        } catch (Exception e) {
            log.warn("Could not mark hole {} in magazine {}", pointer, context.getMagazineIdentifier(), e);
        }
    }

    public static MagazineAttributes attributesOf(final Record dataRecord) {
        return MagazineAttributes.fromStorageMap(dataRecord.getMap(AerospikeConstants.ATTRIBUTES));
    }

    /** A hole marker reads back as a record without the data bin. */
    public static boolean isHoleMarker(final Record dataRecord) {
        return Objects.nonNull(dataRecord) && Objects.isNull(dataRecord.getValue(AerospikeConstants.DATA));
    }

    /** @return the record at that pointer, or null when nothing has been written there. */
    public Record read(final MagazineContext context, final Integer shard, final long pointer) {
        final Key key = dataKey(context, shard, pointer);
        return retryerFactory.call(() -> {
            metrics.aerospikeCall(context.getMagazineIdentifier(), StorageOperation.READ_DATA);
            return client.get(client.getReadPolicyDefault(), key, AerospikeConstants.getDataBins());
        });
    }

    public void delete(final MagazineContext context, final MagazineData<T> magazineData) {
        final Key key = dataKey(context, magazineData.getShard(), magazineData.getFirePointer());
        retryerFactory.call(() -> {
            metrics.aerospikeCall(context.getMagazineIdentifier(), StorageOperation.DELETE_DATA);
            client.delete(deletePolicy, key);
            return true;
        });
    }

    public void deleteAll(final MagazineContext context, final Collection<MagazineData<T>> magazineData) {
        if (magazineData.isEmpty()) {
            return;
        }
        if (magazineData.size() == 1) {
            delete(context, magazineData.iterator().next());
            return;
        }
        final Key[] keys = magazineData.stream()
                .map(data -> dataKey(context, data.getShard(), data.getFirePointer()))
                .toArray(Key[]::new);
        final BatchResults results = retryerFactory.call(() -> {
            metrics.aerospikeCall(context.getMagazineIdentifier(), StorageOperation.BATCH_DELETE_DATA);
            return client.delete(batchPolicy, batchDeletePolicy, keys);
        });
        if (results.status) {
            return;
        }
        for (BatchRecord result : results.records) {
            if (result.resultCode != ResultCode.OK && result.resultCode != ResultCode.KEY_NOT_FOUND_ERROR) {
                throw MagazineExceptions.connectionError(
                        String.format(ErrorMessage.ERROR_BATCH_DELETING_DATA, context.getMagazineIdentifier()),
                        new AerospikeException(result.resultCode));
            }
        }
    }

    public Set<MagazineData<T>> peek(final MagazineContext context,
            final Map<Integer, Set<Long>> shardPointersMap) {
        final List<PeekRequest> requests = new ArrayList<>();
        final List<BatchRead> batchReads = new ArrayList<>();
        for (Map.Entry<Integer, Set<Long>> entry : shardPointersMap.entrySet()) {
            for (long pointer : entry.getValue()) {
                batchReads.add(new BatchRead(dataKey(context, entry.getKey(), pointer),
                        AerospikeConstants.getDataBins()));
                requests.add(new PeekRequest(entry.getKey(), pointer));
            }
        }
        if (batchReads.isEmpty()) {
            return Set.of();
        }

        retryerFactory.call(() -> {
            metrics.aerospikeCall(context.getMagazineIdentifier(), StorageOperation.BATCH_READ_DATA);
            return client.get(client.getBatchPolicyDefault(), batchReads);
        });

        final Set<MagazineData<T>> peeked = new HashSet<>(capacityFor(requests.size()));
        for (int i = 0; i < requests.size(); i++) {
            final BatchRead batchRead = batchReads.get(i);
            if (batchRead.resultCode != ResultCode.OK
                    && batchRead.resultCode != ResultCode.KEY_NOT_FOUND_ERROR) {
                throw MagazineExceptions.connectionError(
                        String.format(ErrorMessage.ERROR_PEEKING_DATA, context.getMagazineIdentifier()), null);
            }
            final Record dataRecord = batchRead.record;
            if (Objects.nonNull(dataRecord) && !isHoleMarker(dataRecord)) {
                final PeekRequest request = requests.get(i);
                peeked.add(new MagazineData<>(
                        clazz.cast(dataRecord.getValue(AerospikeConstants.DATA)),
                        request.pointer(),
                        request.shard(),
                        context.getMagazineIdentifier(),
                        attributesOf(dataRecord)));
            }
        }
        return peeked;
    }

    private Key dataKey(final MagazineContext context, final Integer shard, final long pointer) {
        return new Key(namespace, dataSetName,
                AerospikeNaming.name(context, shard, String.valueOf(pointer)));
    }

    /** Initial capacity that avoids a rehash for the given element count at the default 0.75f. */
    private static int capacityFor(final int expectedSize) {
        return (int) Math.ceil(expectedSize / 0.75d) + 1;
    }

    private record PeekRequest(Integer shard, long pointer) {
    }
}
