package io.github.nitouge.skiff.raft.memory;

import io.github.nitouge.skiff.raft.ApplyBatchSink;
import io.github.nitouge.skiff.storage.WriteBatch;

/**
 * {@link ApplyBatchSink}：内存SM直接写自身，故batch为记数桩、commit为no-op。
 */
public final class InMemoryApplyBatchSink implements ApplyBatchSink {

    @Override
    public WriteBatch newBatch() {
        return new InMemoryWriteBatch();
    }

    @Override
    public void commit(WriteBatch batch) {
        // no-op：内存状态机不经batch持久化。
    }
}
