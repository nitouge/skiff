/**
 * LSM flush触发策略——{@link io.github.nitouge.skiff.storage.lsm.flush.FlushPolicy} 接口与其实现。
 *
 * <h2>职责边界（design contract）</h2>
 *
 * <p>本包是LSM引擎的 <b>策略API</b>，仅一个职责：<b>判断"该不该刷"</b>。
 * 不做其它事。具体而言：
 *
 * <ul>
 *   <li><b>判定（what）</b>：{@link io.github.nitouge.skiff.storage.lsm.flush.FlushPolicy#shouldFlush} 返回true/false——何时触发的策略逻辑。</li>
 *   <li><b>调度（when）</b>：由上层（{@link io.github.nitouge.skiff.storage.lsm.LsmStorageEngine#onTick()} 或写入路径）调用，policy不调度自己。</li>
 *   <li><b>执行（how）</b>：<b>绝不在策略里</b>。policy没有flush方法——所有flush动作走 {@code LsmStorageEngine.flushMemTable()}，
 *       包含WAL/MANIFEST/SSTable的崩溃安全顺序，由引擎单点拥有。</li>
 *   <li><b>观测（observe）</b>：策略不持有metric/logger等横切关注点。引擎统一发 {@code lsm.flush.total} 计数。</li>
 * </ul>
 *
 * <p><b>不引入 {@code flush()} 或 {@code type()}</b>：这三个方法打包进同一接口相当于"策略 = 决策 + 执行 + 元数据"，
 * 把本属引擎的职责搬到策略里，会破坏三件事——
 *
 * <ol>
 *   <li><b>封装</b>：{@code flush()} 要访问 {@code MemTable}、{@code Wal}、{@code SsTableWriter}——它们全是package-private的内部
 *       实现。要让策略能调，要么把内部类全改 {@code public}（封装崩塌），要么把整个引擎引用塞进 {@code FlushContext}。</li>
 *   <li><b>崩溃安全不变量</b>：{@code flushMemTable()} 内有一段严格的顺序——SSTable内容+目录项fsync → MANIFEST fsync →WAL reset。
 *       该顺序错一步就数据损坏；它必须单点拥有，不能让N个policy各自复制一份。</li>
 *   <li><b>{@code HybridFlushPolicy} 的歧义</b>：短路求值后，"该调哪个子策略的 {@code flush()} / 返回哪个子策略的 {@code type()}" 无解。</li>
 * </ol>
 *
 * <p><b>DRY 检查</b>：所有策略的"flush 动作"会写成同一段代码（"memtable → SSTable"）。无差异的代码不属于变化维度，
 * 留在引擎里。
 *
 * <h2>单独成包</h2>
 *
 * <p>这些类型是<b>对外可注入的public API</b>——{@link io.github.nitouge.skiff.storage.lsm.LsmStorageEngineFactory} 组装它们、上层/测试构造它们。
 * 与之相对，{@link io.github.nitouge.skiff.storage.lsm} 主包内有package-private实现类（{@code MemTable}、{@code SsTable*}、
 * {@code Wal}、{@code Manifest}、各 {@code InternalIterator} 等）刻意对外隐藏。把"可注入的策略API"从
 * "包内实现细节"里分出来：
 *
 * <ul>
 *   <li>让主包不再拥挤——一眼看到的是引擎核心，可注入的扩展点放在专门的子包。</li>
 *   <li>扩展点边界清晰——看到 {@code io.github.nitouge.skiff.storage.lsm.flush.*} 就知道"这里是写新策略的地方"，不会误碰 {@code MemTable} 等内部类。</li>
 *   <li>策略仅依赖 {@link io.github.nitouge.skiff.storage.lsm.MemTableView}（主包中 {@code MemTable} 的只读视图接口）——看得到判定所需的
 *       统计量（{@code isEmpty}/{@code approximateBytes}），看不到 {@code MemTable} 全貌。</li>
 * </ul>
 *
 * <h2>当前实现的语义</h2>
 *
 * <ul>
 *   <li>{@link io.github.nitouge.skiff.storage.lsm.flush.SizeFlushPolicy}：MemTable字节数 ≥ 阈值 → 触发（默认4MiB）。</li>
 *   <li>{@link io.github.nitouge.skiff.storage.lsm.flush.TimeFlushPolicy}：距上次flush ≥ 间隔且MemTable非空 → 触发（默认2min，时间源注入为 {@link java.util.function.LongSupplier}）。</li>
 *   <li>{@link io.github.nitouge.skiff.storage.lsm.flush.HybridFlushPolicy}：组合多个子策略，短路求值，任一返回true即触发。工厂默认组合上述两者。</li>
 * </ul>
 *
 * <h2>扩展指南（演进路径，按需求拉动）</h2>
 *
 * <p><b>原则：决策归policy，执行归engine</b>。新加策略时只在 {@link io.github.nitouge.skiff.storage.lsm.flush.FlushPolicy#shouldFlush} 里写判定，
 * 不要给策略添加"动作"方法。需要新策略时按下列模式扩展：
 *
 * <ol>
 *   <li><b>策略需要MemTable之外的信号</b>（如WAL字节数、JVM heap用量）：
 *     <ul>
 *       <li>把 {@link io.github.nitouge.skiff.storage.lsm.MemTableView} 升级为 {@code FlushContext}（包含 {@code MemTableView} + 额外信号）。
 *           一次性机械改动，影响3个现有实现。</li>
 *       <li><b>不要</b>绕过视图直接把引擎或内部类传进policy。</li>
 *     </ul>
 *   </li>
 *
 *   <li><b>策略需要按触发源分类统计</b>（{@code lsm.flush.size_triggered} / {@code time_triggered}）：
 *     <ul>
 *       <li>把 {@code boolean} 升级为 {@code Optional<FlushReason>}（语义："不刷/刷且带原因"）。</li>
 *       <li>引擎收到 {@code Optional} 后发相应metric——policy仍不碰metric。</li>
 *       <li>{@code HybridFlushPolicy} 短路求值后，{@code FlatMap} 第一个非空的reason。</li>
 *     </ul>
 *   </li>
 *
 *   <li><b>需要不同flush动作</b>（罕见，例如"先compact再flush"）：<b>不要在策略里加方法</b>，而是在引擎里加模式
 *       flag（例如 {@code FlushMode}），policy决定mode，引擎按mode执行——policy不碰内部动作。</li>
 * </ol>
 *
 * <p><b>不要做</b>：
 *
 * <ul>
 *   <li>不要把 {@code flush()} / {@code type()} 加进 {@link io.github.nitouge.skiff.storage.lsm.flush.FlushPolicy}。</li>
 *   <li>不要让策略实现类持有引擎引用或任何package-private内部类。</li>
 *   <li>不要在策略里发metric/写日志——保持策略纯判定、横切关注点集中在引擎。</li>
 *   <li>不要把"未来可能用到"的字段塞进policy（YAGNI；待真有需求再升级参数）。</li>
 * </ul>
 *
 * @see io.github.nitouge.skiff.storage.lsm.flush.FlushPolicy
 * @see io.github.nitouge.skiff.storage.lsm.MemTableView
 * @see io.github.nitouge.skiff.storage.lsm.LsmStorageEngine#onTick()
 */
package io.github.nitouge.skiff.storage.lsm.flush;