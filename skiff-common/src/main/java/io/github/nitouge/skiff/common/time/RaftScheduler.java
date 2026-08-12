package io.github.nitouge.skiff.common.time;

/**
 * 单一逻辑执行线索（single logical thread of execution），用于Raft节点的事件循环与计时器。
 *
 * <p>所有交给同一个 {@code RaftScheduler} 的任务都<b>串行</b>执行，
 * 这正是让单线程Raft core拥有全部consensus状态而无需加锁的关键。
 *
 * <ul>
 *   <li><b>生产环境</b>：{@link SingleThreadRaftScheduler}（一条专用线程 + 定时器）。
 *   <li><b>sim模式</b>：一个把执行体塌缩到test driver线程上的同步调度器（确定性，按种子可复现）；
 *       它位于skiff-raft的测试源码中。
 * </ul>
 *
 * <p>线程：在 {@link #start()} 之前不创建任何线程；{@link #close()} 之后不再运行任何任务。
 */
public interface RaftScheduler extends AutoCloseable {

    /** 启动底层执行体（生产环境会在此创建其线程）。sim实现为no-op。 */
    void start();

    /** 在调度线程上尽快运行 {@code task}（FIFO，相对于其它已入队的任务）。 */
    void execute(Runnable task);

    /** 在 {@code delayNanos} 纳秒后于调度线程上运行 {@code task}；返回的句柄可取消尚未触发的任务。 */
    ScheduledHandle schedule(Runnable task, long delayNanos);

    @Override
    void close();

    /** 一个已计划但尚未触发的任务的取消句柄。 */
    interface ScheduledHandle {
        /** 若任务尚未运行则取消之；幂等。 */
        void cancel();
    }
}
