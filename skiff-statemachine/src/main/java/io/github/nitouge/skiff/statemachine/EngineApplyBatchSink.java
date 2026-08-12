package io.github.nitouge.skiff.statemachine;

import io.github.nitouge.skiff.raft.ApplyBatchSink;
import io.github.nitouge.skiff.storage.StorageEngine;
import io.github.nitouge.skiff.storage.WriteBatch;

/**
 * {@link ApplyBatchSink}：apply循环的batch即引擎的 {@link WriteBatch}，commit为一次已sync的
 * {@link StorageEngine#write}，状态机写入的data + lastApplied + session由此崩溃原子地落盘。
 */
public final class EngineApplyBatchSink implements ApplyBatchSink {

    private final StorageEngine engine;

    public EngineApplyBatchSink(StorageEngine engine) {
        this.engine = engine;
    }

    @Override
    public WriteBatch newBatch() {
        return engine.newWriteBatch();
    }

    @Override
    public void commit(WriteBatch batch) {
        engine.write(batch); // sync=true（见RocksDbStorageEngine）
    }
}
