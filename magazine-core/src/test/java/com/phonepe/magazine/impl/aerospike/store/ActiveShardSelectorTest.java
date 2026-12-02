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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.phonepe.magazine.entity.MagazineContext;
import com.phonepe.magazine.entity.MagazineSettings;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class ActiveShardSelectorTest {

    private static final MagazineContext CONTEXT = new MagazineContext("SELECTOR", 2, 4, new MagazineSettings());

    @Test
    void suppressingDoesNotPostponeTheRefresh() throws InterruptedException {
        AtomicInteger loads = new AtomicInteger();
        ActiveShardSelector selector = new ActiveShardSelector(context -> {
            loads.incrementAndGet();
            return new int[]{0, 1, 2, 3};
        }, 1, 0);
        selector.randomShardForFire(CONTEXT);
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(1_200);
        while (System.nanoTime() < deadline) {
            selector.suppress(CONTEXT, 3);
            TimeUnit.MILLISECONDS.sleep(100);
        }
        selector.randomShardForFire(CONTEXT);
        deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        while (loads.get() < 2 && System.nanoTime() < deadline) {
            TimeUnit.MILLISECONDS.sleep(10);
        }
        assertEquals(2, loads.get());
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
