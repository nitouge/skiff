package io.github.nitouge.skiff.storage.raft;

import io.github.nitouge.skiff.proto.gen.SnapshotMeta;

/**
 * 持久化的Raft节点元数据（Raft Figure 2的持久化状态外加snapshot簿记信息）。
 *
 * <p>{@link #setTermAndVote} 必须在一个原子的、已同步的batch中持久化term和vote，将其拆开会
 * 重新引入双重投票（double-vote）的安全性bug。{@code lastApplied} 不在此持久化：它完全由状态机拥有
 * （{@code StateMachine.lastAppliedIndex()}，与用户数据写入同一个 {@code ApplyContext} batch），重启
 * 时由状态机恢复。
 */
public interface RaftMetaStorage {

    /** 持久化的currentTerm；全新节点（无任何持久状态）返回0。 */
    long currentTerm();

    /** 本term已投票给谁；{@code null} 表示本term尚未投票。 */
    String votedFor();

    /** 原子写入term与votedFor（{@code null} 表示清空投票）。详见类级说明的double-vote约束。 */
    void setTermAndVote(long term, String votedFor);

    SnapshotMeta snapshotMeta();

    void setSnapshotMeta(SnapshotMeta meta);

    /** 日志中仍存活的最小index（snapshot之后日志被截断时随之前移）；无截断时为1（Raft日志从1开始）。 */
    long firstLogIndex();

    void setFirstLogIndex(long index);
}
