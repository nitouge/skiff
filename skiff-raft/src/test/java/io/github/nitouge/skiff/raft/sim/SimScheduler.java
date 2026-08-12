package io.github.nitouge.skiff.raft.sim;

import io.github.nitouge.skiff.common.time.RaftScheduler;

import java.util.ArrayDeque;
import java.util.Comparator;
import java.util.PriorityQueue;

/**
 * 确定性的 {@link RaftScheduler}：把整个集群的所有执行体塌缩到test driver线程上（同步executor），
 * 因此事件顺序完全由 (虚拟到期时间, 入队序号) 决定，相同seed可逐字节复现。
 *
 * <p>一个SimScheduler由整个 {@link SimCluster} 共享，从而所有节点的事件被全局串行化。它不创建任何线程；
 * 由SimCluster（driver线程）调用 {@link #drainReady()} / {@link #runNextTimer} / {@link #runUntil} 推进。
 */
final class SimScheduler implements RaftScheduler {

    private static final class Scheduled {
        final long due;
        final long seq;
        final Runnable task;
        boolean cancelled;

        Scheduled(long due, long seq, Runnable task) {
            this.due = due;
            this.seq = seq;
            this.task = task;
        }
    }

    private final SimulatedClock clock;
    private final ArrayDeque<Runnable> ready = new ArrayDeque<>();
    private final PriorityQueue<Scheduled> timed =
            new PriorityQueue<>(Comparator.comparingLong((Scheduled s) -> s.due).thenComparingLong(s -> s.seq));
    private long seq;

    SimScheduler(SimulatedClock clock) {
        this.clock = clock;
    }

    @Override
    public void start() {
        // no-op：由driver线程驱动。
    }

    @Override
    public void execute(Runnable task) {
        ready.add(task);
    }

    @Override
    public ScheduledHandle schedule(Runnable task, long delayNanos) {
        Scheduled s = new Scheduled(clock.nowNanos() + delayNanos, seq++, task);
        timed.add(s);
        return () -> s.cancelled = true;
    }

    @Override
    public void close() {
        // no-op：teardown由SimCluster负责（无线程）。
    }

    // ---- driver驱动 ---------------------------------------------------------

    /** 运行所有“立即”任务，直到清空（运行中可能再入队更多任务）。 */
    void drainReady() {
        Runnable r;
        while ((r = ready.poll()) != null) {
            r.run();
        }
    }

    /** 运行下一个到期时间 ≤ {@code cap} 的定时任务（把时钟推进到其到期时刻）；无可运行任务则返回false。 */
    boolean runNextTimer(long cap) {
        drainReady();
        Scheduled next = peekActive();
        if (next == null || next.due > cap) {
            return false;
        }
        timed.poll();
        clock.setNanos(next.due);
        next.task.run();
        drainReady();
        return true;
    }

    /** 把虚拟时间推进到 {@code target}，沿途按顺序触发所有到期的定时任务。 */
    void runUntil(long target) {
        drainReady();
        Scheduled next;
        while ((next = peekActive()) != null && next.due <= target) {
            timed.poll();
            clock.setNanos(next.due);
            next.task.run();
            drainReady();
        }
        if (clock.nowNanos() < target) {
            clock.setNanos(target);
        }
    }

    private Scheduled peekActive() {
        while (!timed.isEmpty() && timed.peek().cancelled) {
            timed.poll();
        }
        return timed.peek();
    }
}
