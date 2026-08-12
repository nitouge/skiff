package io.github.nitouge.skiff.storage.lsm.flush;

import io.github.nitouge.skiff.storage.lsm.LsmStorageEngine;
import io.github.nitouge.skiff.storage.lsm.MemTableView;

import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

/**
 * 基于时间的flush触发策略。
 *
 * <p>距离上次flush超过 {@code intervalMs} 毫秒且MemTable非空时触发flush。
 * 时间源以 {@link LongSupplier} 注入（默认实现可传 {@link System#currentTimeMillis}），
 * 单测可注入 {@link AtomicLong} 实现确定性时间。
 *
 * <p>无后台线程、无wall-clock依赖；{@link LsmStorageEngine#onTick()} 由上层按需调用，
 * 该策略仅记录"上次触发时刻"用于阈值比较。
 */
public final class TimeFlushPolicy implements FlushPolicy {

    private final long intervalMs;
    private final LongSupplier clockMs;
    private long lastFlushAt;

    public TimeFlushPolicy(long intervalMs, LongSupplier clockMs) {
        if (intervalMs <= 0) {
            throw new IllegalArgumentException("intervalMs must be > 0");
        }
        if (clockMs == null) {
            throw new NullPointerException("clockMs");
        }
        this.intervalMs = intervalMs;
        this.clockMs = clockMs;
        this.lastFlushAt = clockMs.getAsLong();
    }

    public long intervalMs() {
        return intervalMs;
    }

    @Override
    public boolean shouldFlush(MemTableView mem) {
        if (mem.isEmpty()) {
            return false;
        }
        long now = clockMs.getAsLong();
        if (now - lastFlushAt >= intervalMs) {
            lastFlushAt = now;
            return true;
        }
        return false;
    }
}
