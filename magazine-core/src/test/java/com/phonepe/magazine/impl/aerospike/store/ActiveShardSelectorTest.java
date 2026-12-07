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

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.phonepe.magazine.entity.MagazineContext;
import com.phonepe.magazine.entity.MagazineSettings;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class ActiveShardSelectorTest {
    private static final MagazineContext CONTEXT = new MagazineContext("SELECTOR", 2, 4, new MagazineSettings());

    @Test
    void suppressingDoesNotPostponeTheRefresh() {
        AtomicInteger loads = new AtomicInteger();
        ActiveShardSelector selector = new ActiveShardSelector(context -> {
            loads.incrementAndGet();
            return new int[]{0, 1, 2, 3};
        }, 1, 0);
        selector.randomShardForFire(CONTEXT);
        // Keep suppressing past the 1 s refresh time; with write-based refresh this postponed it.
        final long suppressUntil = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(1_200);
        await().pollInterval(Duration.ofMillis(100)).atMost(Duration.ofSeconds(3)).until(() -> {
            selector.suppress(CONTEXT, 3);
            return System.nanoTime() >= suppressUntil;
        });
        selector.randomShardForFire(CONTEXT);
        await().atMost(Duration.ofSeconds(2)).until(() -> loads.get() == 2);
    }

    @Test
    void activeShardCountReadsOnlyTheCache() {
        AtomicInteger loads = new AtomicInteger();
        ActiveShardSelector selector = new ActiveShardSelector(context -> {
            loads.incrementAndGet();
            return new int[]{0, 1, 2};
        }, 5, 0);
        assertTrue(selector.activeShardCount(CONTEXT).isEmpty());
        assertEquals(0, loads.get());
        selector.randomShardForFire(CONTEXT);
        assertEquals(3, selector.activeShardCount(CONTEXT).getAsInt());
        selector.suppress(CONTEXT, 1);
        assertEquals(2, selector.activeShardCount(CONTEXT).getAsInt());
        assertEquals(1, loads.get());
    }
}
