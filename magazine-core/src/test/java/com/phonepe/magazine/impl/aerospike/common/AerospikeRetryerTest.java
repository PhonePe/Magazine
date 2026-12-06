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

import static org.junit.jupiter.api.Assertions.assertSame;
import com.phonepe.magazine.exception.MagazineExceptions;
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
    @Test
    void transientFailuresAreRetriedUntilExhausted() {
        for (final int code : new int[]{ResultCode.TIMEOUT, ResultCode.KEY_BUSY, ResultCode.DEVICE_OVERLOAD,
                ResultCode.PARTITION_UNAVAILABLE, ResultCode.SERVER_NOT_AVAILABLE, ResultCode.NO_MORE_CONNECTIONS}) {
            final AtomicInteger calls = new AtomicInteger();
            final AerospikeRetryer retryer = new AerospikeRetryer(3, 0, 0, AerospikeConstants.RETRYABLE_RESULT_CODES);
            final Callable<Object> failing = failing(calls, code);
            final MagazineException e = assertThrows(MagazineException.class, () -> retryer.call(failing));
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
        final AerospikeRetryer retryer = new AerospikeRetryer(3, 0, 0, AerospikeConstants.RETRYABLE_RESULT_CODES);
        final Callable<Object> failing = failing(calls, ResultCode.PARAMETER_ERROR);
        final MagazineException e = assertThrows(MagazineException.class, () -> retryer.call(failing));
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
        final Callable<Object> parameterError = failing(configured, ResultCode.PARAMETER_ERROR);
        assertThrows(MagazineException.class, () -> retryer.call(parameterError));
        assertEquals(3, configured.get());
        final AtomicInteger dropped = new AtomicInteger();
        final Callable<Object> keyBusy = failing(dropped, ResultCode.KEY_BUSY);
        assertThrows(MagazineException.class, () -> retryer.call(keyBusy));
        assertEquals(1, dropped.get());
    }

    @Test
    void magazineExceptionsPassThroughAndOtherFailuresAreConnectionErrors() {
        final AerospikeRetryer retryer = new AerospikeRetryer(3, 0, 0, AerospikeConstants.RETRYABLE_RESULT_CODES);
        final MagazineException own = MagazineExceptions.invalidRequest("own");
        final Callable<Object> throwsOwn = () -> {
            throw own;
        };
        assertSame(own, assertThrows(MagazineException.class, () -> retryer.call(throwsOwn)));
        final Callable<Object> throwsOther = () -> {
            throw new IllegalStateException("boom");
        };
        assertEquals(ErrorCode.CONNECTION_ERROR,
                assertThrows(MagazineException.class, () -> retryer.call(throwsOther)).getErrorCode());
    }

    @Test
    void interruptDuringBackoffStopsAndKeepsTheFlag() {
        final AerospikeRetryer retryer = new AerospikeRetryer(3, 1_000, 1_000, AerospikeConstants.RETRYABLE_RESULT_CODES);
        final Callable<Object> busy = failing(new AtomicInteger(), ResultCode.KEY_BUSY);
        Thread.currentThread().interrupt();
        try {
            // Retry until the jittered delay is non-zero, which is when the sleep sees the interrupt.
            MagazineException e;
            do {
                e = assertThrows(MagazineException.class, () -> retryer.call(busy));
            } while (!Thread.currentThread().isInterrupted() || e.getCause() instanceof AerospikeException);
            assertEquals(ErrorCode.RETRIES_EXHAUSTED, e.getErrorCode());
        } finally {
            assertTrue(Thread.interrupted());
        }
    }

    private static Callable<Object> failing(final AtomicInteger calls, final int resultCode) {
        return () -> {
            calls.incrementAndGet();
            throw new AerospikeException(resultCode);
        };
    }
}
