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

import com.phonepe.magazine.Magazine;
import com.phonepe.magazine.entity.MagazineAttributes;
import com.phonepe.magazine.entity.MagazineData;
import com.phonepe.magazine.entity.MagazineScope;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MagazineAttributesStorageTest extends AerospikeMagazineTestBase {

    private static final MagazineAttributes ATTRIBUTES = MagazineAttributes.builder()
            .putBytes(0, new byte[]{1, 2, 3})
            .putLong(1, 1_766_400_000_000L)
            .putLong(2, 0L)
            .putStrings(3, Map.of("source", "test"))
            .putString("traceId", "t-1")
            .build();

    @Test
    void fireReturnsTheAttributesStoredWithTheData() {
        final Magazine<String> magazine = magazine("ATTR_FIRE");
        assertTrue(magazine.load("payload", ATTRIBUTES));
        final MagazineData<String> fired = magazine.fire();
        assertEquals("payload", fired.getData());
        assertStored(ATTRIBUTES.getLong(2), fired.getAttributes());
    }

    @Test
    void dataLoadedWithoutAttributesHasNone() {
        final Magazine<String> magazine = magazine("ATTR_NONE");
        assertTrue(magazine.load("payload"));
        assertNull(magazine.fire().getAttributes());
    }

    @Test
    void reloadAndPeekCarryAttributes() {
        final Magazine<String> magazine = magazine("ATTR_RELOAD");
        assertTrue(magazine.load("payload"));
        assertTrue(magazine.load("keeps the shard active"));
        magazine.fire();
        final MagazineAttributes retried = ATTRIBUTES.toBuilder().putLong(2, 1L).build();
        assertTrue(magazine.reload("payload", retried));

        magazine.fire();
        final MagazineData<String> fired = magazine.fire();
        assertEquals("payload", fired.getData());
        assertStored(1L, fired.getAttributes());
        final Set<MagazineData<String>> peeked = magazine.peek(
                Collections.singletonMap(fired.getShard(), Set.of(fired.getFirePointer())));
        assertEquals(1, peeked.size());
        assertStored(1L, peeked.iterator().next().getAttributes());
    }

    private static void assertStored(final Long attempt, final MagazineAttributes stored) {
        assertArrayEquals(new byte[]{1, 2, 3}, stored.getBytes(0));
        assertEquals(1_766_400_000_000L, stored.getLong(1));
        assertEquals(attempt, stored.getLong(2));
        assertEquals(Map.of("source", "test"), stored.getStrings(3));
        assertEquals("t-1", stored.getString("traceId"));
    }

    private Magazine<String> magazine(final String set) {
        return Magazine.<String>builder()
                .magazineIdentifier(set)
                .baseMagazineStorage(buildStorage(
                        buildStorageConfig("NAMESPACE", set, set + "_META", 3600, 7200, 1),
                        String.class, false, "FARM_ID", "CLIENT_ID", MagazineScope.LOCAL, aerospikeClient))
                .build();
    }
}
