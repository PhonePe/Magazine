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

package com.phonepe.magazine.impl.aerospike;

import com.aerospike.client.Record;
import com.phonepe.magazine.Magazine;
import com.phonepe.magazine.core.BaseMagazineStorage;
import com.phonepe.magazine.entity.MagazineScope;
import com.phonepe.magazine.exception.ErrorCode;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link BaseMagazineStorage#NEVER_EXPIRE}: metadata, and optionally data, that never expire.
 */
class MagazineNeverExpireTest extends AerospikeMagazineTestBase {
    private static final int NEVER = BaseMagazineStorage.NEVER_EXPIRE;

    @Test
    void neverExpiringRecordsNeedNeverExpiringMetadata() {
        assertMagazineError(ErrorCode.INVALID_CONFIGURATION, () -> storage("DS_A", "MS_A", NEVER, 3600));
        assertMagazineError(ErrorCode.INVALID_CONFIGURATION, () -> storage("DS_A", "MS_A", 0, NEVER));
        assertMagazineError(ErrorCode.INVALID_CONFIGURATION, () -> storage("DS_A", "MS_A", 3600, -2));
    }

    @Test
    void neverExpiringMetadataWithFiniteRecords() throws Exception {
        final Magazine<String> magazine = magazine("DS_B", "MS_B", 3600, NEVER);
        assertTrue(magazine.load("m1"));
        assertEquals("m1", magazine.fire().getData());

        final List<Record> metadata = scan("FARM_ID_MS_B");
        assertFalse(metadata.isEmpty());
        metadata.forEach(r -> assertEquals(-1, r.getTimeToLive(),
                "pointer, counter and shard configuration records must never expire"));
    }

    @Test
    void neverExpiringRecordsAndMetadata() throws Exception {
        final Magazine<String> magazine = magazine("DS_C", "MS_C", NEVER, NEVER);
        assertTrue(magazine.load("m1"));

        final List<Record> data = scan("FARM_ID_DS_C");
        assertEquals(1, data.size());
        assertEquals(-1, data.get(0).getTimeToLive());
        scan("FARM_ID_MS_C").forEach(r -> assertEquals(-1, r.getTimeToLive()));
    }

    private AerospikeStorage<String> storage(final String dataSet, final String metaSet,
                                             final int recordTtl, final int metaDataTtl) {
        return buildStorage(buildStorageConfig("NAMESPACE", dataSet, metaSet, recordTtl, metaDataTtl, 2),
                String.class, false, "FARM_ID", "CLIENT_ID", MagazineScope.LOCAL, aerospikeClient);
    }

    private Magazine<String> magazine(final String dataSet, final String metaSet,
                                      final int recordTtl, final int metaDataTtl) {
        return Magazine.<String>builder()
                .magazineIdentifier("NEVER_EXPIRE_" + dataSet)
                .baseMagazineStorage(storage(dataSet, metaSet, recordTtl, metaDataTtl))
                .build();
    }

    private List<Record> scan(final String set) {
        final List<Record> records = new ArrayList<>();
        aerospikeClient.scanAll(null, "NAMESPACE", set, (key, record) -> {
            synchronized (records) {
                records.add(record);
            }
        });
        return records;
    }
}
