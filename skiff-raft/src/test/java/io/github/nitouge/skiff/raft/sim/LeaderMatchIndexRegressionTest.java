package io.github.nitouge.skiff.raft.sim;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import io.github.nitouge.skiff.common.ClusterConfig;
import io.github.nitouge.skiff.common.Endpoint;
import io.github.nitouge.skiff.common.NodeId;
import io.github.nitouge.skiff.proto.gen.AppendEntriesRequest;
import io.github.nitouge.skiff.proto.gen.AppendEntriesResponse;
import io.github.nitouge.skiff.proto.gen.InstallSnapshotRequest;
import io.github.nitouge.skiff.proto.gen.InstallSnapshotResponse;
import io.github.nitouge.skiff.proto.gen.KvCommand;
import io.github.nitouge.skiff.proto.gen.KvOp;
import io.github.nitouge.skiff.proto.gen.RequestVoteRequest;
import io.github.nitouge.skiff.proto.gen.RequestVoteResponse;
import io.github.nitouge.skiff.raft.memory.InMemoryKvStateMachine;
import io.github.nitouge.skiff.raft.memory.InMemoryRaftLog;
import io.github.nitouge.skiff.raft.memory.InMemoryRaftMeta;
import io.github.nitouge.skiff.raft.RaftNode;
import io.github.nitouge.skiff.raft.RaftRpcService;
import io.github.nitouge.skiff.raft.RaftTiming;
import io.github.nitouge.skiff.raft.Role;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;

/**
 * 回归测试（review确认的HIGH bug）：leader在AppendEntries成功时必须用<b>自己实际复制到</b>的
 * index（{@code prevLogIndex + entries.size()}）推进matchIndex/nextIndex，而非follower上报的整段
 * {@code lastLogIndex}。
 *
 * <p>这里用一个谎报巨大 {@code lastLogIndex} 的acking stub作为follower。若leader轻信该值，nextIndex
 * 会越界，下一次心跳 {@code appendEntriesTo} 调用 {@code log.termAt(越界)} 抛IndexOutOfBounds，使leader
 * 在心跳任务中崩溃；修复后matchIndex受leader自身复制范围约束，集群保持稳定。
 */
class LeaderMatchIndexRegressionTest {

    @Test
    void leaderToleratesInflatedFollowerLastLogIndex() {
        ClusterConfig cluster = threeNodeCluster();
        SimulatedClock clock = new SimulatedClock(0);
        SimScheduler scheduler = new SimScheduler(clock);
        SimNetwork network = new SimNetwork(scheduler);

        InMemoryRaftMeta n1Meta = new InMemoryRaftMeta();
        RaftNode n1 =
                new RaftNode(
                        NodeId.of("n1"),
                        cluster,
                        new InMemoryRaftLog(n1Meta),
                        n1Meta,
                        new InMemoryKvStateMachine(),
                        new SimTransport(network, NodeId.of("n1")),
                        scheduler,
                        clock,
                        RaftTiming.defaults(),
                        1L);
        network.register(NodeId.of("n1"), n1);
        network.register(NodeId.of("n2"), new AckingPeer());
        network.register(NodeId.of("n3"), new AckingPeer());

        n1.start();
        scheduler.drainReady();
        long cap = clock.nowNanos() + Duration.ofSeconds(2).toNanos();
        while (n1.role() != Role.LEADER && scheduler.runNextTimer(cap)) {
            // 当选
        }
        assertThat(n1.role()).isEqualTo(Role.LEADER);
        assertThat(n1.commitIndex()).as("NOOP经多数ack提交").isEqualTo(1L);
        assertThat(n1.lastLogIndex()).isEqualTo(1L);

        // 多轮心跳：谎报的lastLogIndex绝不能使nextIndex越界、leader崩溃。
        cap = clock.nowNanos() + Duration.ofSeconds(2).toNanos();
        for (int i = 0; i < 50 && scheduler.runNextTimer(cap); i++) {
            // 触发心跳
        }
        assertThat(n1.role()).isEqualTo(Role.LEADER);
        assertThat(n1.commitIndex()).isEqualTo(n1.lastLogIndex());

        // propose仍能正常复制 + 提交 + 应用。
        CompletableFuture<Long> applied = n1.propose(setCommand("k", "v"));
        scheduler.drainReady();
        assertThat(applied).isCompletedWithValue(2L);
        assertThat(n1.commitIndex()).isEqualTo(2L);
    }

    private static ClusterConfig threeNodeCluster() {
        Map<NodeId, Endpoint> peers = new LinkedHashMap<>();
        peers.put(NodeId.of("n1"), new Endpoint("127.0.0.1", 7001));
        peers.put(NodeId.of("n2"), new Endpoint("127.0.0.1", 7002));
        peers.put(NodeId.of("n3"), new Endpoint("127.0.0.1", 7003));
        return new ClusterConfig(peers);
    }

    private static byte[] setCommand(String key, String value) {
        return KvCommand.newBuilder()
                .setOp(KvOp.SET)
                .setKey(ByteString.copyFromUtf8(key))
                .setValue(ByteString.copyFromUtf8(value))
                .build()
                .toByteArray();
    }

    /** 授票并对AppendEntries谎报success + 巨大lastLogIndex的stub follower。 */
    private static final class AckingPeer implements RaftRpcService {
        @Override
        public CompletableFuture<RequestVoteResponse> handleRequestVote(RequestVoteRequest req) {
            // pre-vote用假想term（currentTerm+1）；真实peer回的是自己的term（candidate的currentTerm = req.term-1），
            // 故stub对pre-vote回req.term-1，避免candidate误判“我落后了”而退位。
            long respTerm = req.getPreVote() ? Math.max(0, req.getTerm() - 1) : req.getTerm();
            return CompletableFuture.completedFuture(
                    RequestVoteResponse.newBuilder()
                            .setTerm(respTerm)
                            .setVoteGranted(true)
                            .setPreVote(req.getPreVote()) // 回显pre_vote，使n1能走完pre-vote → 真选举
                            .build());
        }

        @Override
        public CompletableFuture<AppendEntriesResponse> handleAppendEntries(AppendEntriesRequest req) {
            return CompletableFuture.completedFuture(
                    AppendEntriesResponse.newBuilder()
                            .setTerm(req.getTerm())
                            .setSuccess(true)
                            .setLastLogIndex(9999) // 谎报：远超leader实际复制范围
                            .build());
        }

        @Override
        public CompletableFuture<InstallSnapshotResponse> handleInstallSnapshot(
                InstallSnapshotRequest req) {
            return CompletableFuture.failedFuture(new UnsupportedOperationException("stub peer"));
        }

        @Override
        public void handleTimeoutNow(io.github.nitouge.skiff.proto.gen.TimeoutNowRequest req) {
            // stub：忽略
        }
    }
}
