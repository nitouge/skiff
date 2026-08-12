package io.github.nitouge.skiff.raft.core;

import io.github.nitouge.skiff.common.NodeId;
import io.github.nitouge.skiff.raft.RaftNode;
import io.github.nitouge.skiff.raft.Role;

import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;

/**
 * Raft的易失（volatile）状态——由单线程的 {@link RaftNode} 独占，并由 {@link RaftCore} 原地变更。
 * 持久化状态（{@code currentTerm} / {@code votedFor} / log）不在这里，而由 {@code RaftMetaStorage} /
 * {@code RaftLogStorage} 持有。
 */
public final class RaftState {

    public Role role = Role.FOLLOWER;
    public NodeId leaderId; // 已知的当前leader；可能为null

    public long commitIndex; // 已知已提交的最高index
    public long lastApplied; // 已应用到状态机的最高index
    long noOpIndex; // 当前term的no-op的index（ReadIndex门槛；仅RaftCore用）

    // ---- 成员配置：当前生效的投票者集合 ----
    /**
     * 当前生效的成员配置（投票者集合）。<b>一经append即生效</b>（caller-side，未提交也算）——派生自log中
     * 最高index的CONFIG entry（无则snapshot内嵌config，再无则bootstrap）。quorum/计票/提交计数/ReadIndex
     * 确认全部以此为准。{@link #clearLeaderBookkeeping} <b>不</b>清它（配置来自log，不随角色变化）。
     */
    public Configuration config = Configuration.EMPTY;

    /** Leader侧：正在追赶（catch-up）、尚未计入quorum的非投票learner（addServer）。退位/当选时清空。 */
    final Set<NodeId> learners = new LinkedHashSet<>();

    /** Leader侧：正在追赶以待提升为voter的那个新服务器（一次仅允许一个变更在途）；null = 无。 */
    NodeId addingServer;

    /** {@link #addingServer} 需追平到的index（其matchIndex达到即提升为voter）。 */
    long addingServerTargetIndex;

    /** Candidate：本轮已获得的选票（仅其大小有意义，故用HashSet无碍确定性）。 */
    final Set<NodeId> votesGranted = new HashSet<>();

    /** Leader：每个peer下一条要发送/已匹配的index。 */
    final Map<NodeId, Long> nextIndex = new HashMap<>();
    final Map<NodeId, Long> matchIndex = new HashMap<>();

    // ---- ReadIndex：leader经心跳ack确认仍是leader ----
    long readContext; // leader单调递增的确认上下文（每次发起ReadIndex自增）
    final Map<NodeId, Long> ackedContext = new HashMap<>(); // 每peer最近回显的read_context
    public long confirmedReadContext; // 已被quorum ack的最高context（派生；RaftNode据此判定读就绪）

    // ---- Pre-Vote / leadership transfer ----
    boolean preVoting; // 处于pre-vote阶段（尚未自增/持久化term）
    final Set<NodeId> preVotesGranted = new HashSet<>(); // pre-vote已获授予（含self）
    public NodeId transferTarget; // leader正在向其转移领导权的目标（非null时拒绝新propose）

    /** Leader视角的最大复制滞后（{@code lastLogIndex - min matchIndex}）——可观测性gauge。非leader时为0。 */
    public long maxReplicationLag(long lastLogIndex) {
        long max = 0;
        for (long mi : matchIndex.values()) {
            max = Math.max(max, lastLogIndex - mi);
        }
        return max;
    }

    /**
     * 角色转换时（start/退位/当选）重置全部leader/candidate的瞬态簿记，使旧term的状态不残留。
     * 故意<b>不</b>清 {@link #config}——生效配置派生自log，不随角色变化。
     */
    void clearLeaderBookkeeping() {
        votesGranted.clear();
        nextIndex.clear();
        matchIndex.clear();
        ackedContext.clear();
        readContext = 0;
        confirmedReadContext = 0;
        noOpIndex = 0; // 防御：becomeLeader会用本term的NO-OP index覆盖它；清零使ReadIndex的读下界不残留旧值
        preVoting = false;
        preVotesGranted.clear();
        transferTarget = null;
        learners.clear(); // 成员变更：learner追赶是leader侧的瞬态簿记，新leader/退位后绝不延续（config本身不在此清）。
        addingServer = null;
        addingServerTargetIndex = 0;
    }
}
