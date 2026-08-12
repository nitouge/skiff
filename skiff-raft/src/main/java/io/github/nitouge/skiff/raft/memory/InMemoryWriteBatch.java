package io.github.nitouge.skiff.raft.memory;

import io.github.nitouge.skiff.storage.ColumnFamilyHandle;
import io.github.nitouge.skiff.storage.WriteBatch;

/**
 * {@link WriteBatch} 接缝桩（seam stub）：内存KV状态机直接写自己的Map，不经batch，因此这里只记数。
 * RocksDB的WriteBatch会真正承载data + lastApplied + session-dedup的崩溃原子提交。
 */
public final class InMemoryWriteBatch implements WriteBatch {

    private int count;

    @Override
    public void put(ColumnFamilyHandle cf, byte[] key, byte[] value) {
        count++;
    }

    @Override
    public void delete(ColumnFamilyHandle cf, byte[] key) {
        count++;
    }

    @Override
    public void deleteRange(ColumnFamilyHandle cf, byte[] beginInclusive, byte[] endExclusive) {
        count++;
    }

    @Override
    public int count() {
        return count;
    }

    @Override
    public void close() {
        // no-op
    }
}
