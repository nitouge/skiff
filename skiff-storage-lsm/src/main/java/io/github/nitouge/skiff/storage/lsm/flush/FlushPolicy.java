package io.github.nitouge.skiff.storage.lsm.flush;

import io.github.nitouge.skiff.storage.lsm.LsmStorageEngine;
import io.github.nitouge.skiff.storage.lsm.LsmStorageEngineFactory;
import io.github.nitouge.skiff.storage.lsm.MemTableView;

/**
 * Flush触发策略——决定何时将MemTable刷写到SSTable。
 *
 * <h2>职责（design contract）</h2>
 *
 * <p>本接口是LSM引擎的 <b>策略API</b>，仅一个职责：<b>判断"该不该刷"</b>。具体而言：
 *
 * <ul>
 *   <li><b>判定（what）</b>：{@link #shouldFlush} 返回true/false——何时触发的策略逻辑。这是策略唯一的方法。</li>
 *   <li><b>调度（when）</b>：由上层（{@link LsmStorageEngine#onTick()} 或写入路径）调用；<b>策略不调度自己</b>，也无后台线程。</li>
 *   <li><b>执行（how）</b>：<b>绝不在策略里</b>。本接口没有flush方法——所有flush动作走 {@code LsmStorageEngine.flushMemTable()}，
 *       包含WAL/MANIFEST/SSTable的崩溃安全顺序，由引擎单点拥有。</li>
 *   <li><b>观测（observe）</b>：策略不持有metric/logger等横切关注点。引擎统一发 {@code lsm.flush.total} 计数。</li>
 * </ul>
 *
 * <p>详见包级文档（{@code flush/package-info.html}）的"职责边界"与"演进指南"——那里列了
 * <b>不</b>要扩展的方向（如给策略加 {@code flush()} / {@code type()}）以及真正出现新需求时的演进路径
 * （如升级 {@link MemTableView} 为 {@code FlushContext}、{@code boolean} 升级为 {@code Optional<FlushReason>}）。
 *
 * <h2>为何单独成包</h2>
 *
 * <p>本包（{@link io.github.nitouge.skiff.storage.lsm.flush}）从主包拆出：这些类型是<b>对外可注入的public API</b>——
 * {@link LsmStorageEngineFactory} 组装它们、上层/测试构造它们，与主包内十余个package-private实现类
 * （{@code MemTable}、{@code SsTable*}、{@code Wal}、{@code Manifest} 等）刻意分开。
 * 策略仅依赖 {@link MemTableView} 只读视图，看不到 {@code MemTable} 全貌。
 *
 * <h2>线程与确定性</h2>
 *
 * <p>无后台线程、无wall-clock硬编码依赖（时间由 {@link TimeFlushPolicy} 的 {@link java.util.function.LongSupplier} 注入）。
 * 单元测试可用 {@link java.util.concurrent.atomic.AtomicLong} 实现确定性时间。
 *
 * @see <a href="package-info.html">包级文档（flush/package-info）—— 职责边界、扩展指南、演进路径</a>
 * @see MemTableView
 * @see LsmStorageEngine#onTick()
 */
@FunctionalInterface
public interface FlushPolicy {

    /**
     * 判断是否应该触发flush。
     *
     * <p>本方法<b>必须为纯函数</b>（除{@link TimeFlushPolicy}类内部记录的 {@code lastFlushAt} 等状态）——
     * 同一 {@code mem} 状态在重复调用中应给出确定性答案，便于上层在测试中重放。
     *
     * <p>实现注意：
     * <ul>
     *   <li>不要在此方法内做I/O（不读盘、不写盘、不发网络）——本方法被频繁调用。</li>
     *   <li>不要做阻塞操作（无锁、无等待）——{@link LsmStorageEngine#onTick()} 在Raft调度线程上调用。</li>
     *   <li>不要发metric/写日志——横切关注点集中在引擎侧。</li>
     * </ul>
     *
     * @param mem 当前MemTable的只读视图（{@link MemTableView}）。仅看得到 {@code isEmpty} / {@code approximateBytes}，
     *            看不到 {@code MemTable} 全貌——这是有意的封装边界。
     * @return true-应该flush；false-保持现状
     */
    boolean shouldFlush(MemTableView mem);
}
