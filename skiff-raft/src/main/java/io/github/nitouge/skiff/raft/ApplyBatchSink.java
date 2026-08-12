package io.github.nitouge.skiff.raft;

import io.github.nitouge.skiff.raft.memory.InMemoryApplyBatchSink;
import io.github.nitouge.skiff.storage.WriteBatch;

/**
 * apply循环为每条已提交entry创建并提交的“apply batch”。状态机把data + lastApplied + session-dedup写入
 * 该batch，循环再提交它——使apply具备崩溃原子性与幂等性。
 *
 * <ul>
 *   <li><b>内存SM</b>：{@link InMemoryApplyBatchSink}，commit为no-op（SM直接写自身Map）。
 *   <li><b>StorageEngine后端</b>：基于引擎的实现，commit = 一次已sync的 {@code engine.write(batch)}。
 * </ul>
 */
public interface ApplyBatchSink {

    WriteBatch newBatch();

    /** 持久化（commit）该batch；engine后端为一次synced写，内存后端为no-op。 */
    void commit(WriteBatch batch);
}
