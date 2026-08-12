package io.github.nitouge.skiff.raft;

import io.github.nitouge.skiff.storage.raft.ApplyContext;

/**
 * Raft驱动的复制状态机（replicated state machine）。实现必须是确定性的：在每个节点上应用相同的已提交log
 * 会产生完全一致的状态。
 *
 * <p>Snapshot相关方法在apply线程上内联执行，并且必须包含client-session去重表，
 * 否则在snapshot install之后，被重试的非幂等操作会被重复应用。
 */
public interface StateMachine {

    /**
     * 应用一条已提交的命令，将所有由此产生的写入（包括 {@code lastApplied}）暂存到 {@code ctx.batch()} 中；
     * apply循环负责提交该batch。返回呈现给等待中的客户端的值（可能为 {@code null}）。
     */
    Object apply(ApplyContext ctx, byte[] command);

    /**
     * 将当前状态序列化到 {@code writer}（在apply线程上内联执行）。快照必须自包含
     * {@code lastApplied} 与client-session去重表，否则install后无法恢复正确的去重语义。
     */
    void takeSnapshot(SnapshotWriter writer);

    /**
     * 用 {@code reader} 中的快照替换当前全部状态（在apply线程上内联执行）。完成后
     * {@link #lastAppliedIndex()} 应反映快照内记录的值。
     */
    void restoreSnapshot(SnapshotReader reader);

    /**
     * 状态机已应用到的最高log index。由状态机自身持久化（而非Raft meta），重启后用于
     * 续接apply：{@code lastApplied} 从此值起步。
     */
    long lastAppliedIndex();
}
