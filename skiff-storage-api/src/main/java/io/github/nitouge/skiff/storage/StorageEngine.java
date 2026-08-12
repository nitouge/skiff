package io.github.nitouge.skiff.storage;

import io.github.nitouge.skiff.common.metrics.Metrics;

import java.nio.file.Path;

/**
 * 存储引擎抽象（Storage SPI）。
 *
 * <p>由RocksDB与自研LSM引擎共同实现，通过同一套与存储引擎无关（engine-agnostic）的契约测试（contract test）
 * 验证行为一致性，因此可通过配置切换实现，而无需修改任何Raft或状态机代码。
 *
 * <p>接口刻意保持最小化（minimal surface）。范围读取仅通过 {@link #newIterator} 暴露，
 * 不提供 {@code scan()} 等便捷方法，从而要求LSM实现真正的归并迭代器（merging iterator），
 * 而不是依赖一次性物化（materialization）结果。
 *
 * <p>当前暂不暴露 {@code ReadOptions}、{@code WriteOptions}、{@code Snapshot}、
 * {@code StorageStats} 等实现相关扩展点；待持久性（durability）、一致性语义或性能优化
 * 存在实际需求时再演进接口，避免过早抽象（premature abstraction）。
 */
public interface StorageEngine extends AutoCloseable {

    void open(StorageOptions options);

    @Override
    void close();

    /** 将memtable/缓冲区刷写（flush）到持久化存储；若 {@code waitForFlush} 为真，则阻塞直至完成。 */
    void flush(boolean waitForFlush);

    ColumnFamilyHandle defaultColumnFamily();

    ColumnFamilyHandle createColumnFamily(String name);

    ColumnFamilyHandle columnFamily(String name);

    byte[] get(ColumnFamilyHandle cf, byte[] key);

    void put(ColumnFamilyHandle cf, byte[] key, byte[] value);

    void delete(ColumnFamilyHandle cf, byte[] key);

    void deleteRange(ColumnFamilyHandle cf, byte[] beginInclusive, byte[] endExclusive);

    WriteBatch newWriteBatch();

    void write(WriteBatch batch);

    KeyValueIterator newIterator(ColumnFamilyHandle cf);

    /**
     * 在 {@code targetDir} 处为整个引擎创建一个一致的、某一时间点的检查点（checkpoint），用于生成
     * Raft snapshot。对它的断言必须基于可恢复性（recoverability），而非基于文件布局（file-layout）
     * （这样RocksDB和LSM才能同时满足）。
     */
    void checkpoint(Path targetDir);

    /**
     * 注入指标门面。默认no-op，因此装配层（{@code SkiffNode}）可对<b>任意</b>引擎统一调用本方法，无需
     * {@code instanceof} 下转到具体引擎类型——关心可观测性的实现（RocksDB/LSM）各自重写，发出存储级计数/计时。
     */
    default void setMetrics(Metrics metrics) {
        // 默认no-op：不发指标的实现无需重写。
    }

    /**
     * 上层调度器的tick入口——由拥有时钟的一方（如 {@code RaftNode} 调度线程）周期性调用，给存储引擎一个
     * 检查其内部维护（如按大小/时间触发flush）的机会。默认no-op：不需要外部调度的引擎（如RocksDB，自带
     * 后台线程）无需重写；自研LSM重写此方法委派其 {@code FlushPolicy}。
     *
     * <p>约定：调用方在其单一逻辑线程上调用，故实现无需自加锁（与"单线程使用"不变量一致）。
     */
    default void onTick() {
        // 默认no-op：不感知外部调度的引擎无需重写。
    }
}
