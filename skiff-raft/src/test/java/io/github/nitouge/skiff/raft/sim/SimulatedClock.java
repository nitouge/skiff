package io.github.nitouge.skiff.raft.sim;

import io.github.nitouge.skiff.common.time.Clock;

/**
 * 虚拟时钟（virtual clock）：时间只在 {@link SimScheduler} 触发定时任务或测试推进时前进，而非墙钟（wall clock）。
 * 这是确定性测试的基础——相同seed → 相同的定时与事件顺序。
 */
final class SimulatedClock implements Clock {

    private long nanos;

    SimulatedClock(long startNanos) {
        this.nanos = startNanos;
    }

    @Override
    public long nowNanos() {
        return nanos;
    }

    /** 仅供 {@link SimScheduler} 推进虚拟时间。 */
    void setNanos(long nanos) {
        if (nanos < this.nanos) {
            throw new IllegalArgumentException("clock must not go backwards: " + this.nanos + " -> " + nanos);
        }
        this.nanos = nanos;
    }
}
