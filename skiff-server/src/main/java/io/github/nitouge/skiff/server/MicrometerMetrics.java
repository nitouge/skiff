package io.github.nitouge.skiff.server;

import io.github.nitouge.skiff.common.metrics.Metrics;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

/**
 * {@link Metrics} 门面到Micrometer {@link MeterRegistry} 的适配器——这是门面背后的Micrometer：
 * 共识核心只依赖 {@code Metrics} 接口，由接线层（skiff-server）注入本适配器，从而可接任意Micrometer
 * 后端（Prometheus/JMX/…）。指标名中的 {@code .} 即Micrometer的层级名。
 */
public final class MicrometerMetrics implements Metrics {

    private final MeterRegistry registry;
    // 两个缓存都用于按name只注册一次：gauge不可重复注册，timer缓存则省去每次记录的查表开销。
    private final ConcurrentHashMap<String, AtomicLong> gaugeHolders = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Timer> timerCache = new ConcurrentHashMap<>();

    public MicrometerMetrics(MeterRegistry registry) {
        this.registry = registry;
    }

    @Override
    public void counter(String name) {
        registry.counter(name).increment();
    }

    @Override
    public void registerGauge(String name, LongSupplier supplier) {
        // Micrometer的Gauge需要一个被弱引用持有的目标对象；用AtomicLong当占位目标，采集时由lambda回调
        // supplier取当前值。computeIfAbsent保证同名gauge只注册一次（重复注册会被Micrometer忽略）。
        gaugeHolders.computeIfAbsent(
                name,
                n -> {
                    AtomicLong holder = new AtomicLong();
                    Gauge.builder(n, holder, h -> supplier.getAsLong()).register(registry);
                    return holder;
                });
    }

    @Override
    public void recordTime(String name, long nanos) {
        timerCache.computeIfAbsent(name, registry::timer).record(nanos, TimeUnit.NANOSECONDS);
    }
}
