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

import com.phonepe.magazine.entity.MagazineSettings;
import com.phonepe.magazine.impl.aerospike.common.AerospikeConstants;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@AllArgsConstructor
@NoArgsConstructor
public class AerospikeStorageConfig {

    private String namespace;
    private String metaSetName;
    private String dataSetName;
    @Builder.Default
    private int recordTtl = 30 * 24 * 60 * 60;  // 30 days
    /**
     * Shard count used only when <em>creating</em> a magazine. For an existing magazine the
     * persisted count is authoritative and this is ignored, which lets one storage instance serve
     * magazines with differing shard counts.
     * <p>
     * Shards spread records across partitions and keep any one metadata record from becoming a hot
     * key. They no longer dilute fire-pointer contention, so the default is modest: every extra
     * shard widens the active-shard batch read.
     */
    @Builder.Default
    private int shards = AerospikeConstants.DEFAULT_SHARDS;
    /**
     * Permit widening an existing magazine's shard count to {@link #shards}. Off by default:
     * shard count is shared, persisted state and must not be mutated as a side effect of boot.
     * Narrowing is never possible, and an unsharded magazine can never be promoted to sharded.
     */
    @Builder.Default
    private boolean allowShardIncrease = false;
    @Builder.Default
    private int metaDataTtl = 2 * 30 * 24 * 60 * 60; // 2 months
    /** Deletes leave tombstones. Enterprise Edition only: set false on Community Edition. */
    @Builder.Default
    private boolean durableDelete = true;
    /** How the magazine behaves: metadata mode, shard refresh, fire history, hole skips, metrics. */
    @Builder.Default
    private MagazineSettings settings = new MagazineSettings();
    @Builder.Default
    private AerospikeRetryConfig retry = new AerospikeRetryConfig();
}
