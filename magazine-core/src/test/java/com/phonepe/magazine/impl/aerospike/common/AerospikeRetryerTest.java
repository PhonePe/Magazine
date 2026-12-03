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

package com.phonepe.magazine.impl.aerospike.common;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.aerospike.client.AerospikeException;
import com.aerospike.client.ResultCode;
import com.phonepe.magazine.exception.ErrorCode;
import com.phonepe.magazine.exception.MagazineException;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class AerospikeRetryerTest {

    private static Callable<Object> failing(final AtomicInteger calls, final int resultCode) {
        return () -> {
            calls.incrementAndGet();
            throw new AerospikeException(resultCode);
        };
    }

    @Test
    void transientFailuresAreRetriedUntilExhausted() {
        for (final int code : new int[]{ResultCode.TIMEOUT, ResultCode.KEY_BUSY, ResultCode.DEVICE_OVERLOAD,
                ResultCode.PARTITION_UNAVAILABLE, ResultCode.SERVER_NOT_AVAILABLE, ResultCode.NO_MORE_CONNECTIONS}) {
            final AtomicInteger calls = new AtomicInteger();
            final MagazineException e = assertThrows(MagazineException.class,
                    () -> new AerospikeRetryer(3, 0, 0, AerospikeConstants.RETRYABLE_RESULT_CODES).call(failing(calls, code)));
            assertEquals(ErrorCode.RETRIES_EXHAUSTED, e.getErrorCode());
            assertEquals(3, calls.get(), "code " + code);
        }
    }

    @Test
    void successAfterTransientFailureReturnsValue() {
        final AtomicInteger calls = new AtomicInteger();
        assertEquals("ok", new AerospikeRetryer(3, 0, 0, AerospikeConstants.RETRYABLE_RESULT_CODES).call(() -> {
            if (calls.incrementAndGet() < 3) {
                throw new AerospikeException(ResultCode.KEY_BUSY);
            }
            return "ok";
        }));
    }

    @Test
    void nonTransientFailureIsNotRetried() {
        final AtomicInteger calls = new AtomicInteger();
        final MagazineException e = assertThrows(MagazineException.class,
                () -> new AerospikeRetryer(3, 0, 0, AerospikeConstants.RETRYABLE_RESULT_CODES).call(failing(calls, ResultCode.PARAMETER_ERROR)));
        assertEquals(ErrorCode.RETRIES_EXHAUSTED, e.getErrorCode());
        assertEquals(1, calls.get());
    }

    @Test
    void delayIsJitteredWithinExponentialCap() {
        final AerospikeRetryer retryer = new AerospikeRetryer(5, 20, 50, AerospikeConstants.RETRYABLE_RESULT_CODES);
        for (int i = 0; i < 1_000; i++) {
            assertTrue(retryer.delayBefore(1) <= 20);
            assertTrue(retryer.delayBefore(2) <= 40);
            final long capped = retryer.delayBefore(4);
            assertTrue(capped >= 0 && capped <= 50);
        }
    }

    @Test
    void configuredResultCodesReplaceDefaults() {
        final AerospikeRetryer retryer = new AerospikeRetryer(3, 0, 0, Set.of(ResultCode.PARAMETER_ERROR));
        final AtomicInteger configured = new AtomicInteger();
        assertThrows(MagazineException.class, () -> retryer.call(failing(configured, ResultCode.PARAMETER_ERROR)));
        assertEquals(3, configured.get());
        final AtomicInteger dropped = new AtomicInteger();
        assertThrows(MagazineException.class, () -> retryer.call(failing(dropped, ResultCode.KEY_BUSY)));
        assertEquals(1, dropped.get());
    }
}
