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

import com.phonepe.magazine.impl.aerospike.common.AerospikeConstants;
import java.util.Set;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Retry of transient Aerospike failures: capped exponential backoff with full jitter.
 */
@Data
@Builder
@AllArgsConstructor
@NoArgsConstructor
public class AerospikeRetryConfig {

    @Builder.Default
    private int maxAttempts = AerospikeConstants.MAX_RETRIES;
    @Builder.Default
    private long baseDelayMs = AerospikeConstants.RETRY_BASE_DELAY_MS;
    @Builder.Default
    private long maxDelayMs = AerospikeConstants.RETRY_MAX_DELAY_MS;
    /** Aerospike result codes to retry; any other failure fails on the first attempt. */
    @Builder.Default
    private Set<Integer> retryableResultCodes = AerospikeConstants.RETRYABLE_RESULT_CODES;
}
