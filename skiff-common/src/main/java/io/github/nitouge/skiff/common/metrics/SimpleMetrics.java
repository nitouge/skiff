package io.github.nitouge.skiff.common.metrics;

import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

/**
 * 进程内、可查询的 {@link Metrics} 实现——无外部依赖。供单测断言指标被记录，亦可作为health/dump端点的
 * 数据源。counter用 {@link AtomicLong}；gauge存取值器、查询时轮询；timer累计count/total/max（纳秒）。线程安全。
 */
public final class SimpleMetrics implements Metrics {

    private final Map<String, AtomicLong> counters = new ConcurrentHashMap<>();
    private final Map<String, LongSupplier> gauges = new ConcurrentHashMap<>();
    private final Map<String, TimerStat> timers = new ConcurrentHashMap<>();

    private static final class TimerStat {
        final AtomicLong count = new AtomicLong();
        final AtomicLong totalNanos = new AtomicLong();
        final AtomicLong maxNanos = new AtomicLong();
    }

    @Override
    public void counter(String name) {
        counters.computeIfAbsent(name, n -> new AtomicLong()).incrementAndGet();
    }

    @Override
    public void registerGauge(String name, LongSupplier supplier) {
        gauges.put(name, supplier);
    }

    @Override
    public void recordTime(String name, long nanos) {
        TimerStat t = timers.computeIfAbsent(name, n -> new TimerStat());
        t.count.incrementAndGet();
        t.totalNanos.addAndGet(nanos);
        // 无锁取最大值：CAS重试直到 max(旧值, nanos) 写入；初值0对非负耗时即正确。
        t.maxNanos.accumulateAndGet(nanos, Math::max);
    }

    // ---- 查询 ----------------------------------------------------------------

    public long counterValue(String name) {
        AtomicLong c = counters.get(name);
        return c == null ? 0 : c.get();
    }

    /** gauge的当前值（轮询取值器）；未注册返回 {@code 0}。 */
    public long gaugeValue(String name) {
        LongSupplier g = gauges.get(name);
        return g == null ? 0 : g.getAsLong();
    }

    public long timerCount(String name) {
        TimerStat t = timers.get(name);
        return t == null ? 0 : t.count.get();
    }

    public long timerTotalNanos(String name) {
        TimerStat t = timers.get(name);
        return t == null ? 0 : t.totalNanos.get();
    }

    public long timerMaxNanos(String name) {
        TimerStat t = timers.get(name);
        return t == null ? 0 : t.maxNanos.get();
    }

    /** 全部指标的快照文本（counters/gauges/timers），供health/转储端点。 */
    public String snapshot() {
        StringBuilder sb = new StringBuilder();
        sb.append("counters:\n");
        new TreeMap<>(counters).forEach((k, v) -> sb.append("  ").append(k).append('=').append(v.get()).append('\n'));
        sb.append("gauges:\n");
        new TreeMap<>(gauges).forEach((k, v) -> sb.append("  ").append(k).append('=').append(v.getAsLong()).append('\n'));
        sb.append("timers (count/avgUs/maxUs):\n");
        new TreeMap<>(timers)
                .forEach(
                        (k, t) -> {
                            long c = t.count.get();
                            long avgUs = c == 0 ? 0 : t.totalNanos.get() / c / 1000;
                            sb.append("  ").append(k).append('=').append(c).append('/').append(avgUs)
                                    .append('/').append(t.maxNanos.get() / 1000).append('\n');
                        });
        return sb.toString();
    }
}
