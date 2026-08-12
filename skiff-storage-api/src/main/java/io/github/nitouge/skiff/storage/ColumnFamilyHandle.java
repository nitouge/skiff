package io.github.nitouge.skiff.storage;

/**
 * 指向 {@link StorageEngine} 内某个column family（独立keyspace，键空间）的不透明句柄（opaque handle）。
 * 由引擎通过 {@link StorageEngine#createColumnFamily}/{@link StorageEngine#columnFamily}
 * 创建并返回，之后原样回传给引擎的各项读写操作；具体实现（RocksDB/自研LSM）在背后封装各自的引擎内部句柄。
 *
 * <p>Skiff使用三个column family：{@code raft-log}、{@code raft-meta} 和 {@code kv-data}。
 */
public interface ColumnFamilyHandle {

    /** 该column family的名字，即创建/查找时传入的字符串。 */
    String name();
}
