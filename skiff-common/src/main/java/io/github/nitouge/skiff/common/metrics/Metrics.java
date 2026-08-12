package io.github.nitouge.skiff.common.metrics;

import java.util.function.LongSupplier;

/**
 * 指标门面。共识核心只依赖这个<b>接口</b>，不依赖Micrometer——故metrics实现可插拔：{@link NoOpMetrics}
 * （默认、零开销）、{@link SimpleMetrics}（进程内可查询，供测试 + health端点）、或Micrometer适配器（由接线层注入）。
 *
 * <p>三类原语：<b>counter</b>（单调计数，如选举次数、propose次数）、<b>gauge</b>（注册一个被轮询的取值器，如
 * term/commitIndex/每peer复制滞后）、<b>timer</b>（记录一次耗时纳秒，如apply/flush/compaction）。
 */
public interface Metrics {

    /** 名为 {@code name} 的计数器自增1。 */
    void counter(String name);

    /** 注册一个被轮询的gauge——{@code supplier} 在采集时被调用以取当前值（如 {@code () -> state.commitIndex}）。 */
    void registerGauge(String name, LongSupplier supplier);

    /** 向名为 {@code name} 的计时器记录一次耗时（纳秒）。 */
    void recordTime(String name, long nanos);
}
