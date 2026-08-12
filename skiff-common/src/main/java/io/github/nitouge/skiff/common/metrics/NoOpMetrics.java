package io.github.nitouge.skiff.common.metrics;

import java.util.function.LongSupplier;

/**
 * 零开销的 {@link Metrics} 默认实现——未注入metrics时使用，所有方法均为空操作，不分配、不记录。
 *
 * <p>无状态，故 {@link #INSTANCE} 单例可被任意线程共享。
 */
public final class NoOpMetrics implements Metrics {

    public static final NoOpMetrics INSTANCE = new NoOpMetrics();

    private NoOpMetrics() {
    }

    @Override
    public void counter(String name) {
    }

    @Override
    public void registerGauge(String name, LongSupplier supplier) {
    }

    @Override
    public void recordTime(String name, long nanos) {
    }
}
