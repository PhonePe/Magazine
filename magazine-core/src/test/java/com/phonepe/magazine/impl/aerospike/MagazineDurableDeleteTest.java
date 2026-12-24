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

import com.aerospike.client.Info;
import com.aerospike.client.cluster.Node;
import com.phonepe.magazine.Magazine;
import com.phonepe.magazine.entity.MagazineScope;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MagazineDurableDeleteTest extends AerospikeMagazineTestBase {

    @Test
    void durableDeleteIsOnByDefault() {
        assertTrue(AerospikeStorageConfig.builder().build().isDurableDelete());
    }

    @Test
    void durableDeletesLeaveTombstones() throws Exception {
        final Magazine<String> magazine = magazine("DD_ON", true);
        assertTrue(magazine.load("m1"));
        assertTrue(magazine.load("m2"));
        assertTrue(magazine.load("m3"));
        final long before = tombstones();
        magazine.delete(magazine.fire());
        magazine.deleteAll(List.of(magazine.fire(), magazine.fire()));
        assertEquals(before + 3, tombstones());
    }

    @Test
    void plainDeletesLeaveNoTombstones() throws Exception {
        final Magazine<String> magazine = magazine("DD_OFF", false);
        assertTrue(magazine.load("m1"));
        assertTrue(magazine.load("m2"));
        assertTrue(magazine.load("m3"));
        final long before = tombstones();
        magazine.delete(magazine.fire());
        magazine.deleteAll(List.of(magazine.fire(), magazine.fire()));
        assertEquals(before, tombstones());
    }

    private long tombstones() {
        long total = 0;
        for (Node node : aerospikeClient.getNodes()) {
            final String stats = Info.request(node, "namespace/NAMESPACE");
            for (String stat : stats.split(";")) {
                if (stat.startsWith("tombstones=")) {
                    total += Long.parseLong(stat.substring("tombstones=".length()));
                }
            }
        }
        return total;
    }

    private Magazine<String> magazine(final String set, final boolean durableDelete) {
        final AerospikeStorageConfig config = buildStorageConfig("NAMESPACE", set, set + "_META", 3600, 7200, 1);
        config.setDurableDelete(durableDelete);
        return Magazine.<String>builder()
                .magazineIdentifier(set)
                .baseMagazineStorage(buildStorage(config, String.class, false, "FARM_ID", "CLIENT_ID",
                        MagazineScope.LOCAL, aerospikeClient))
                .build();
    }
}
