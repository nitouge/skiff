package io.github.nitouge.skiff.storage.lsm;

import io.github.nitouge.skiff.storage.lsm.flush.FlushPolicy;

/**
 * {@link MemTable} 的只读视图——{@link FlushPolicy} 判定所需的最小信息面。
 *
 * <h2>存在的意义</h2>
 *
 * <p>{@code FlushPolicy} 是public API（工厂/上层/跨模块测试都在构造它），而 {@link MemTable}
 * 是包内实现细节（package-private）。若让policy直接依赖 {@code MemTable}，public接口就泄漏了内部
 * 类型。用这个窄接口把二者解耦：policy只看到它关心的统计量，{@code MemTable} 实现它但类本身仍不对外可见。
 *
 * <h2>演进路径</h2>
 *
 * <p>当策略需要MemTable之外的信号（如WAL字节数、JVM heap用量），把本接口升级为
 * {@code FlushContext}（包含 {@code MemTableView} + 额外信号）；policy的方法签名从
 * {@code shouldFlush(MemTableView)} 变成 {@code shouldFlush(FlushContext)}。一次性机械改动,
 * 所有现有实现同步迁移。届时 {@code MemTableView} 仍作为 {@code FlushContext} 的成员视图存在，不再是顶层契约。
 *
 * <p>不要做：
 * <ul>
 *   <li>不要在这里加I/O相关方法（不读盘、不读JVM 状态）——超出统计量就升级到 {@code FlushContext}。</li>
 *   <li>不要把方法塞进 {@code MemTable} 让policy直接看——目的是把policy与 {@code MemTable} 全貌解耦。</li>
 *   <li>不要预测性地加"未来可能用到"的字段（YAGNI；等真有需求再加）。</li>
 * </ul>
 *
 * @see FlushPolicy
 * @see MemTable
 */
public interface MemTableView {

    /** 是否为空（无点版本、无范围墓碑）。 */
    boolean isEmpty();

    /** 粗略估算的已用字节（每次写时累加，非精确）。 */
    long approximateBytes();
}
