package io.github.nitouge.skiff.common.time;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;

/**
 * 生产环境的 {@link RaftScheduler}：单线程的 {@link ScheduledExecutorService}，因此所有Raft事件与
 * 计时器都在同一条线程上串行执行。
 *
 * <p>线程在 {@link #start()} 中创建（而非构造时），从而一个尚未启动的节点不会泄漏任何线程（引导测试依赖这一点）。
 */
public final class SingleThreadRaftScheduler implements RaftScheduler {

    private final String threadName;

    // volatile：start()/close() 持锁写，而execute()/schedule()不持锁读（热路径），借此安全发布。
    private volatile ScheduledExecutorService exec;

    public SingleThreadRaftScheduler(String nodeId) {
        this.threadName = "skiff-raft-" + nodeId;
    }

    @Override
    public synchronized void start() {
        if (exec != null) {
            throw new IllegalStateException("scheduler already started: " + threadName);
        }
        ThreadFactory tf =
                r -> {
                    Thread t = new Thread(r, threadName);
                    // 非守护线程：进程不会在Raft事件循环仍在运行时退出，须经close()显式停止。
                    t.setDaemon(false);
                    return t;
                };
        this.exec = Executors.newSingleThreadScheduledExecutor(tf);
    }

    @Override
    public void execute(Runnable task) {
        requireStarted().execute(task);
    }

    @Override
    public ScheduledHandle schedule(Runnable task, long delayNanos) {
        ScheduledFuture<?> f = requireStarted().schedule(task, delayNanos, TimeUnit.NANOSECONDS);
        return () -> f.cancel(false);
    }

    private ScheduledExecutorService requireStarted() {
        ScheduledExecutorService e = exec;
        if (e == null) {
            throw new IllegalStateException("scheduler not started: " + threadName);
        }
        return e;
    }

    @Override
    public synchronized void close() {
        ScheduledExecutorService e = exec;
        if (e == null) {
            return;
        }
        // 先清空exec，使后续execute()/schedule()立即抛IllegalStateException而非投向正在关闭的线程池。
        exec = null;
        e.shutdownNow();
        try {
            e.awaitTermination(5, TimeUnit.SECONDS);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        }
    }
}
