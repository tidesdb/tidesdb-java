/**
 *
 * Copyright (C) TidesDB
 *
 * Original Author: Alex Gaetano Padula
 *
 * Licensed under the Mozilla Public License, v. 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.mozilla.org/en-US/MPL/2.0/
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.tidesdb;

/**
 * The result of {@link Transaction#getLatest(ColumnFamily, byte[])}: the newest
 * committed value of a key and the sequence to pass to
 * {@link Transaction#setWriteBase(ColumnFamily, byte[], long)}.
 */
public class LatestValue {

    private final byte[] value;
    private final long seq;

    public LatestValue(byte[] value, long seq) {
        this.value = value;
        this.seq = seq;
    }

    /**
     * Gets the value bytes.
     *
     * @return the value, or {@code null} if the key is absent
     */
    public byte[] getValue() {
        return value;
    }

    /**
     * Gets the sequence to validate a write of the key from. It is set for an
     * absent key too, and for a key the transaction already wrote it is the
     * sequence that write is already checked from. The engine's sequence is
     * unsigned, so compare with {@link Long#compareUnsigned(long, long)}.
     *
     * @return the sequence
     */
    public long getSeq() {
        return seq;
    }
}
