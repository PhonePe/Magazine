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
import lombok.AccessLevel;
import lombok.AllArgsConstructor;
import lombok.Getter;

/** What a magazine maintains in its per-shard metadata. */
@Getter
@AllArgsConstructor(access = AccessLevel.PRIVATE)
public enum MetadataMode {
    /** Load/fire pointers plus counters of records actually written and delivered. */
    POINTERS_AND_COUNTERS(0),
    /**
     * Pointers only: counters are neither written nor stored (one metadata write per load and fire
     * instead of two). getMetaData reports counters equal to the pointers, which include holes and
     * claimed-but-undelivered slots.
     */
    POINTERS_ONLY(1);

    /** Persisted value; explicit rather than the ordinal so reordering constants cannot change it. */
    private final int code;

    public static MetadataMode fromCode(final int code) {
        for (MetadataMode mode : values()) {
            if (mode.code == code) {
                return mode;
            }
        }
        throw MagazineExceptions.invalidConfiguration("Unknown metadata mode: " + code);
    }
}
