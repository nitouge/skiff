package io.github.nitouge.skiff.raft.sim;

import io.github.nitouge.skiff.common.ClusterConfig;
import io.github.nitouge.skiff.common.Endpoint;
import io.github.nitouge.skiff.common.NodeId;
import io.github.nitouge.skiff.proto.gen.EntryType;
import io.github.nitouge.skiff.proto.gen.LogEntry;
import io.github.nitouge.skiff.proto.gen.SnapshotMeta;
import io.github.nitouge.skiff.raft.RaftNode;
import io.github.nitouge.skiff.raft.RaftTiming;
import io.github.nitouge.skiff.raft.Role;
import io.github.nitouge.skiff.raft.SnapshotReader;
import io.github.nitouge.skiff.raft.SnapshotWriter;
import io.github.nitouge.skiff.raft.StateMachine;
import io.github.nitouge.skiff.raft.memory.InMemoryRaftLog;
import io.github.nitouge.skiff.raft.memory.InMemoryRaftMeta;
import io.github.nitouge.skiff.storage.raft.ApplyContext;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 回归测试（审计修复）：恢复时 {@code lastApplied} 必须不低于snapshot边界。
 *
 * <p>生产状态机（{@code KvStateMachine}）只在<b>应用一条DATA entry</b> 时把 {@code lastApplied} 落盘——NOOP/CONFIG
 * 不更新它。因此当snapshot的 {@code lastIncludedIndex} 恰落在一条NOOP/CONFIG上（如选举后无新写、或成员变更后立即
 * 压缩）时，持久化的 {@code stateMachine.lastAppliedIndex()} 会<b>滞后于</b> snapshot边界。若 {@link RaftNode#start()}
 * 直接采信它（而不取与 {@code snapshotMeta.lastIncludedIndex} 的较大者），恢复后 {@code lastApplied} 会低于
 * {@code firstLogIndex-1}；之后commit推进时apply循环会去读已被前缀压缩掉的entry，抛IndexOutOfBounds（崩溃/卡死）。
 *
 * <p>本测试用一个“汇报值滞后于snapshot边界”的状态机桩复现该场景：snapshot边界 = 8，但状态机只汇报已应用到5。
 */
class SnapshotBoundaryRecoveryTest {

    @Test
    void recoveryClampsLastAppliedToSnapshotBoundary() {
        ClusterConfig cluster = singleNodeCluster();
        SimulatedClock clock = new SimulatedClock(0);
        SimScheduler scheduler = new SimScheduler(clock);

        // 模拟"压缩到 index 8（一条NOOP），但持久化状态机只把lastApplied推进到上一条DATA = 5"的崩溃后磁盘态。
        InMemoryRaftMeta meta = new InMemoryRaftMeta();
        meta.setSnapshotMeta(SnapshotMeta.newBuilder().setLastIncludedIndex(8).setLastIncludedTerm(1).build());
        InMemoryRaftLog log = new InMemoryRaftLog(meta);
        log.reset(9); // 前缀压缩到8之后：firstLogIndex=9，[1..8]已丢弃
        log.appendEntries(List.of(noop(9, 1), noop(10, 1))); // 边界之后还有两条已复制的entry

        LaggingStateMachine sm = new LaggingStateMachine(5); // 汇报滞后值5（< snapshot边界8）

        RaftNode node = buildNode(cluster, log, meta, sm, scheduler, clock);
        node.start();
        scheduler.drainReady();

        // 修复点：lastApplied取max(状态机汇报=5, snapshot边界=8) = 8；未修复时为5（< firstLogIndex-1），
        // 随后会读到被压缩的entry。
        assertThat(node.lastApplied())
                .as("恢复后lastApplied不低于snapshot边界")
                .isEqualTo(8L);

        // 驱动其当选leader：会追加当前term的NOOP并提交，apply循环从9起逐条应用——绝不能去读已压缩的[6..8]。
        advanceUntilLeader(scheduler, clock, node);
        assertThat(node.role()).isEqualTo(Role.LEADER);
        // 提交并应用到了新NOOP（index 11），没有因读取压缩区间而崩溃/卡死。
        assertThat(node.lastApplied())
                .as("当选后apply推进到新NOOP，未触碰被压缩的[6..8]")
                .isGreaterThanOrEqualTo(node.commitIndex());
        assertThat(node.commitIndex()).isGreaterThanOrEqualTo(11L);
    }

    // --- helpers --------------------------------------------------------------

    private static RaftNode buildNode(
            ClusterConfig cluster,
            InMemoryRaftLog log,
            InMemoryRaftMeta meta,
            StateMachine sm,
            SimScheduler scheduler,
            SimulatedClock clock) {
        SimNetwork network = new SimNetwork(scheduler);
        RaftNode node =
                new RaftNode(
                        NodeId.of("n1"),
                        cluster,
                        log,
                        meta,
                        sm,
                        new SimTransport(network, NodeId.of("n1")),
                        scheduler,
                        clock,
                        RaftTiming.defaults(),
                        1L);
        network.register(NodeId.of("n1"), node);
        return node;
    }

    private static void advanceUntilLeader(SimScheduler scheduler, SimulatedClock clock, RaftNode node) {
        long cap = clock.nowNanos() + Duration.ofSeconds(2).toNanos();
        while (node.role() != Role.LEADER && scheduler.runNextTimer(cap)) {
            // 推进定时器直到当选
        }
    }

    private static LogEntry noop(long index, long term) {
        return LogEntry.newBuilder().setIndex(index).setTerm(term).setType(EntryType.NOOP).build();
    }

    private static ClusterConfig singleNodeCluster() {
        Map<NodeId, Endpoint> peers = new LinkedHashMap<>();
        peers.put(NodeId.of("n1"), new Endpoint("127.0.0.1", 7001));
        return new ClusterConfig(peers);
    }

    /** 状态机桩：{@link #lastAppliedIndex()} 汇报一个滞后于snapshot边界的值（复现持久化lastApplied滞后）。 */
    private static final class LaggingStateMachine implements StateMachine {
        private long applied;

        LaggingStateMachine(long reportedApplied) {
            this.applied = reportedApplied;
        }

        @Override
        public Object apply(ApplyContext ctx, byte[] command) {
            applied = ctx.index();
            return null;
        }

        @Override
        public long lastAppliedIndex() {
            return applied;
        }

        @Override
        public void takeSnapshot(SnapshotWriter writer) {
        }

        @Override
        public void restoreSnapshot(SnapshotReader reader) {
        }
    }
}
