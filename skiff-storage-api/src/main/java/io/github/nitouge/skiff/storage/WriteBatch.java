package io.github.nitouge.skiff.storage;

/**
 * 一组以原子方式应用（atomically-applied）的变更（mutation）。通过
 * {@link StorageEngine#newWriteBatch()} 获取，暂存（stage）写入，然后用
 * {@link StorageEngine#write(WriteBatch)} 提交（commit）。崩溃原子（crash-atomic）的apply
 * 依赖于状态机把数据 + lastApplied + session-dedup（会话去重）暂存进同一个batch。
 */
public interface WriteBatch extends AutoCloseable {

    void put(ColumnFamilyHandle cf, byte[] key, byte[] value);

    void delete(ColumnFamilyHandle cf, byte[] key);

    /** 删除 {@code [beginInclusive, endExclusive)} 区间内的所有key，Raft前缀截断（prefix-truncation）需要它。 */
    void deleteRange(ColumnFamilyHandle cf, byte[] beginInclusive, byte[] endExclusive);

    /** 已暂存的变更（mutation）数量。 */
    int count();

    /** 释放底层资源（如RocksDB的本地内存）；窄化 {@link AutoCloseable} 契约，不再抛出受检异常。 */
    @Override
    void close();
}
