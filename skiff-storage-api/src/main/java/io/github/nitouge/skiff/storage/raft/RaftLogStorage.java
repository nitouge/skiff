package io.github.nitouge.skiff.storage.raft;

import io.github.nitouge.skiff.proto.gen.LogEntry;
import io.github.nitouge.skiff.storage.StorageEngine;

import java.util.List;

/**
 * 基于 {@link StorageEngine} 的Raft log持久化。
 *
 * <p>log的key是一个8字节的BIG-ENDIAN（大端）index，使字典序等同于数值序，任何little-endian
 * （小端）或字符串编码都会破坏 {@code seekToLast} 以及连续的 {@code deleteRange} 截断（一项需重点关注
 * 的风险）。空log时：{@code firstLogIndex == lastLogIndex + 1}。
 */
public interface RaftLogStorage {

    long firstLogIndex();

    long lastLogIndex();

    /**
     * 返回 {@code index} 处entry的term。{@code index == 0} 约定返回0（哨兵）；当 {@code index}
     * 恰好落在压缩边界（即已被丢弃但等于snapshot的last_included_index）时返回snapshot的
     * last_included_term，否则越界抛出。leader复制时prevLogIndex可能正落在该边界，故此特例必不可少。
     */
    long termAt(long index);

    /** 读取 {@code index} 处entry；index不在 {@code [firstLogIndex, lastLogIndex]} 内则抛出。 */
    LogEntry getEntry(long index);

    /** 在一个已同步的WriteBatch中追加（fsync，外加目录fsync，在entry被ack之前完成）。 */
    void appendEntries(List<LogEntry> entries);

    /** 丢弃 {@code lastIndexKept} 之后的entry；在任何后续重新追加之前必须先fsync。 */
    void truncateSuffix(long lastIndexKept);

    /** 通过range tombstone（区间墓碑）丢弃 {@code firstIndexKept} 之前的entry（log compaction，日志压缩）。 */
    void truncatePrefix(long firstIndexKept);

    /** 清空log并从 {@code nextLogIndex} 重新开始编号（在InstallSnapshot之后）。 */
    void reset(long nextLogIndex);
}
