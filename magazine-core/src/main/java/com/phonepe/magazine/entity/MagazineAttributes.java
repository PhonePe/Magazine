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

import lombok.AccessLevel;
import lombok.RequiredArgsConstructor;
import lombok.ToString;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Typed metadata stored alongside a message. Keys are non-negative {@code int}s or non-blank
 * {@code String}s ({@code 1} and {@code "1"} are different keys); values are {@code long},
 * {@code String}, {@code byte[]} or {@code Map<String, String>}. Small int keys are the most compact.
 */
@ToString
@RequiredArgsConstructor(access = AccessLevel.PRIVATE)
public final class MagazineAttributes {

    public enum ValueType { LONG, STRING, BYTES, STRINGS }

    public static final int MAX_ENTRIES = 32;
    public static final int MAX_KEY_LENGTH = 64;

    /** Keys are {@link Long} or {@link String}, which is how the storage reads them back. */
    private final Map<Object, Object> values;

    public static Builder builder() {
        return new Builder(new LinkedHashMap<>());
    }

    /** Storage SPI: rebuilds attributes from a stored map; null or empty yields null. */
    public static MagazineAttributes fromStorageMap(final Map<?, ?> stored) {
        if (Objects.isNull(stored) || stored.isEmpty()) {
            return null;
        }
        final Builder builder = builder();
        stored.forEach(builder::putStored);
        return builder.build();
    }

    public Builder toBuilder() {
        return new Builder(new LinkedHashMap<>(values));
    }

    public boolean isEmpty() {
        return values.isEmpty();
    }

    /** @return the type stored under the key, or null when absent. */
    public ValueType typeOf(final int key) {
        return typeOfValue(values.get(intKey(key)));
    }

    public ValueType typeOf(final String key) {
        return typeOfValue(values.get(stringKey(key)));
    }

    public Long getLong(final int key) {
        return typed(intKey(key), Long.class);
    }

    public Long getLong(final String key) {
        return typed(stringKey(key), Long.class);
    }

    public String getString(final int key) {
        return typed(intKey(key), String.class);
    }

    public String getString(final String key) {
        return typed(stringKey(key), String.class);
    }

    public byte[] getBytes(final int key) {
        return copyOf(typed(intKey(key), byte[].class));
    }

    public byte[] getBytes(final String key) {
        return copyOf(typed(stringKey(key), byte[].class));
    }

    @SuppressWarnings("unchecked")
    public Map<String, String> getStrings(final int key) {
        return typed(intKey(key), Map.class);
    }

    @SuppressWarnings("unchecked")
    public Map<String, String> getStrings(final String key) {
        return typed(stringKey(key), Map.class);
    }

    /** Storage SPI: the entries as stored. */
    public Map<Object, Object> toStorageMap() {
        return values;
    }

    private <V> V typed(final Object key, final Class<V> type) {
        final Object value = values.get(key);
        if (Objects.isNull(value)) {
            return null;
        }
        if (!type.isInstance(value)) {
            throw new IllegalStateException(String.format("Attribute '%s' is a %s, not a %s.",
                    key, value.getClass().getSimpleName(), type.getSimpleName()));
        }
        return type.cast(value);
    }

    private static ValueType typeOfValue(final Object value) {
        if (value instanceof Long) {
            return ValueType.LONG;
        }
        if (value instanceof String) {
            return ValueType.STRING;
        }
        if (value instanceof byte[]) {
            return ValueType.BYTES;
        }
        return value instanceof Map ? ValueType.STRINGS : null;
    }

    private static byte[] copyOf(final byte[] bytes) {
        return Objects.isNull(bytes) ? null : bytes.clone();
    }

    private static Long intKey(final int key) {
        if (key < 0) {
            throw new IllegalArgumentException("Attribute keys must not be negative.");
        }
        return (long) key;
    }

    private static String stringKey(final String key) {
        if (Objects.isNull(key) || key.isBlank() || key.length() > MAX_KEY_LENGTH) {
            throw new IllegalArgumentException(
                    String.format("Attribute keys must be non-blank and at most %d characters.", MAX_KEY_LENGTH));
        }
        return key;
    }

    /** Hand-written: Lombok's builder cannot validate keys or restrict value types. */
    @RequiredArgsConstructor(access = AccessLevel.PRIVATE)
    public static final class Builder {
        private final Map<Object, Object> values;

        public Builder putLong(final int key, final long value) {
            return put(intKey(key), value);
        }

        public Builder putLong(final String key, final long value) {
            return put(stringKey(key), value);
        }

        public Builder putString(final int key, final String value) {
            return put(intKey(key), Objects.requireNonNull(value, "value"));
        }

        public Builder putString(final String key, final String value) {
            return put(stringKey(key), Objects.requireNonNull(value, "value"));
        }

        public Builder putBytes(final int key, final byte[] value) {
            return put(intKey(key), Objects.requireNonNull(value, "value").clone());
        }

        public Builder putBytes(final String key, final byte[] value) {
            return put(stringKey(key), Objects.requireNonNull(value, "value").clone());
        }

        public Builder putStrings(final int key, final Map<String, String> value) {
            return put(intKey(key), copy(value));
        }

        public Builder putStrings(final String key, final Map<String, String> value) {
            return put(stringKey(key), copy(value));
        }

        public MagazineAttributes build() {
            return new MagazineAttributes(Collections.unmodifiableMap(new LinkedHashMap<>(values)));
        }

        private void putStored(final Object key, final Object value) {
            final Object storedKey = key instanceof Number number ? intKey(Math.toIntExact(number.longValue()))
                    : stringKey((String) key);
            if (value instanceof Number number) {
                put(storedKey, number.longValue());
            } else if (value instanceof String || value instanceof byte[]) {
                put(storedKey, value);
            } else if (value instanceof Map<?, ?> map) {
                final Map<String, String> strings = new LinkedHashMap<>();
                map.forEach((k, v) -> strings.put(String.valueOf(k), String.valueOf(v)));
                put(storedKey, Collections.unmodifiableMap(strings));
            } else {
                throw new IllegalStateException("Unsupported stored attribute type for key " + key);
            }
        }

        private Builder put(final Object key, final Object value) {
            if (!values.containsKey(key) && values.size() >= MAX_ENTRIES) {
                throw new IllegalArgumentException(
                        String.format("At most %d attributes are allowed.", MAX_ENTRIES));
            }
            values.put(key, value);
            return this;
        }

        private static Map<String, String> copy(final Map<String, String> value) {
            Objects.requireNonNull(value, "value");
            final Map<String, String> copy = new LinkedHashMap<>();
            value.forEach((k, v) -> copy.put(Objects.requireNonNull(k, "key"), Objects.requireNonNull(v, "value")));
            return Collections.unmodifiableMap(copy);
        }
    }
}
