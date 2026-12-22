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

import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class MagazineAttributesTest {

    @Test
    void intAndStringKeysAreDistinct() {
        final MagazineAttributes attributes = MagazineAttributes.builder()
                .putLong(1, 7L)
                .putString("1", "seven")
                .build();
        assertEquals(7L, attributes.getLong(1));
        assertEquals("seven", attributes.getString("1"));
    }

    @Test
    void readingTheWrongTypeFails() {
        final MagazineAttributes attributes = MagazineAttributes.builder().putLong(2, 1L).build();
        assertThrows(IllegalStateException.class, () -> attributes.getString(2));
        assertEquals(MagazineAttributes.ValueType.LONG, attributes.typeOf(2));
        assertNull(attributes.typeOf(3));
        assertNull(attributes.getString(3));
    }

    @Test
    void keysAreValidated() {
        final MagazineAttributes.Builder builder = MagazineAttributes.builder();
        assertThrows(IllegalArgumentException.class, () -> builder.putLong(-1, 1L));
        assertThrows(IllegalArgumentException.class, () -> builder.putLong(" ", 1L));
        assertThrows(IllegalArgumentException.class,
                () -> builder.putLong("k".repeat(MagazineAttributes.MAX_KEY_LENGTH + 1), 1L));
    }

    @Test
    void entryCountIsBounded() {
        final MagazineAttributes.Builder builder = MagazineAttributes.builder();
        for (int i = 0; i < MagazineAttributes.MAX_ENTRIES; i++) {
            builder.putLong(i, i);
        }
        builder.putLong(0, 99L);
        assertThrows(IllegalArgumentException.class, () -> builder.putLong(MagazineAttributes.MAX_ENTRIES, 1L));
    }

    @Test
    void bytesAreCopied() {
        final byte[] id = {1, 2, 3};
        final MagazineAttributes attributes = MagazineAttributes.builder().putBytes(0, id).build();
        id[0] = 9;
        assertArrayEquals(new byte[]{1, 2, 3}, attributes.getBytes(0));
        attributes.getBytes(0)[1] = 9;
        assertArrayEquals(new byte[]{1, 2, 3}, attributes.getBytes(0));
    }

    @Test
    void storageMapRoundTripsAsAerospikeReturnsIt() {
        final Map<Object, Object> stored = Map.of(
                0L, new byte[]{1, 2}, 2L, 3L, 3L, Map.of("k", "v"), "trace", "t-1");
        final MagazineAttributes attributes = MagazineAttributes.fromStorageMap(stored);
        assertArrayEquals(new byte[]{1, 2}, attributes.getBytes(0));
        assertEquals(3L, attributes.getLong(2));
        assertEquals(Map.of("k", "v"), attributes.getStrings(3));
        assertEquals("t-1", attributes.getString("trace"));
        assertEquals(MagazineAttributes.ValueType.BYTES, attributes.typeOf(0));
        assertNull(MagazineAttributes.fromStorageMap(Map.of()));
    }

    @Test
    void toBuilderKeepsAndUpdatesEntries() {
        final MagazineAttributes original = MagazineAttributes.builder().putLong(2, 0L).putString(5, "x").build();
        final MagazineAttributes updated = original.toBuilder().putLong(2, 1L).build();
        assertEquals(1L, updated.getLong(2));
        assertEquals("x", updated.getString(5));
        assertEquals(0L, original.getLong(2));
    }
}
