package io.github.nitouge.skiff.raft.sim;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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
import io.github.nitouge.skiff.raft.NotLeaderException;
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
 * 锁定leader退位时pending propose的语义。
 *
 * <p>用授票stub作为n2/n3：n1可经RequestVote当选leader（选举预演），但stub不做AppendEntries
 * 复制确认，因此多节点下NOOP/DATA均达不到quorum、不会提交，propose停留在pending。随后投递
 * 一个更高term的RequestVote迫使n1退位，验证pending future以 {@link NotLeaderException} 失败而非永久挂起。
 */
class LeadershipChangeM1Test {

    @Test
    void proposeFailsWithNotLeaderWhenLeaderStepsDown() {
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
        network.register(NodeId.of("n2"), new VoteGrantingPeer());
        network.register(NodeId.of("n3"), new VoteGrantingPeer());

        n1.start();
        scheduler.drainReady();

        // n1选举超时 -> 向stub peer请求选票 -> 获多数 -> 成为leader（term 1）。
        long cap = clock.nowNanos() + Duration.ofSeconds(2).toNanos();
        while (n1.role() != Role.LEADER && scheduler.runNextTimer(cap)) {
            // 推进定时器直到n1当选
        }
        assertThat(n1.role()).isEqualTo(Role.LEADER);
        long leaderTerm = n1.currentTerm();
        assertThat(n1.commitIndex()).as("多节点：NOOP未达quorum，未提交").isZero();

        // propose：append DATA(index 2)，但stub不复制确认，故quorum未达 -> 永远pending。
        CompletableFuture<Long> pending = n1.propose(setCommand("x", "1"));
        scheduler.drainReady();
        assertThat(pending).isNotDone();
        assertThat(n1.commitIndex()).isZero();

        // 更高term的AppendEntries（新leader的心跳）-> n1退位 -> pending future以NotLeaderException失败。
        // 注意：leader-stickiness下leader会忽略更高term的RequestVote（不退位），只在更高term的
        // AppendEntries上退位——这正是leader得知自己已被取代的真实路径。
        AppendEntriesRequest higherTerm =
                AppendEntriesRequest.newBuilder()
                        .setTerm(leaderTerm + 1)
                        .setLeaderId("n2")
                        .setPrevLogIndex(0)
                        .setPrevLogTerm(0)
                        .setLeaderCommit(0)
                        .build();
        n1.handleAppendEntries(higherTerm);
        scheduler.drainReady();

        assertThat(n1.role()).isEqualTo(Role.FOLLOWER);
        assertThat(pending).isCompletedExceptionally();
        assertThatThrownBy(pending::join).hasCauseInstanceOf(NotLeaderException.class);
    }

    // --- helpers --------------------------------------------------------------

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

    /** 始终授票（含 pre-vote）、不做复制的stub peer（仅用于驱动n1当选并保持pending）。 */
    private static final class VoteGrantingPeer implements RaftRpcService {
        @Override
        public CompletableFuture<RequestVoteResponse> handleRequestVote(RequestVoteRequest req) {
            // pre-vote用假想term；真实peer回自己的term（= candidate 的currentTerm = req.term-1），故stub
            // 对pre-vote回req.term-1，避免candidate误判落后而退位。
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
            return CompletableFuture.failedFuture(new UnsupportedOperationException("stub peer"));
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
