package io.github.nitouge.skiff.rpc;

import io.github.nitouge.skiff.common.ClusterConfig;
import io.github.nitouge.skiff.common.Endpoint;
import io.github.nitouge.skiff.common.NodeId;
import io.github.nitouge.skiff.proto.gen.AppendEntriesRequest;
import io.github.nitouge.skiff.proto.gen.AppendEntriesResponse;
import io.github.nitouge.skiff.proto.gen.InstallSnapshotRequest;
import io.github.nitouge.skiff.proto.gen.InstallSnapshotResponse;
import io.github.nitouge.skiff.proto.gen.RequestVoteRequest;
import io.github.nitouge.skiff.proto.gen.RequestVoteResponse;
import io.github.nitouge.skiff.proto.gen.TimeoutNowRequest;
import io.github.nitouge.skiff.raft.RaftRpcService;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 传输层测试：超时使future以异常完成；被杀死并重启的peer在下次发送时自动重连。
 */
class NettyTransportTest {

    private static final NodeId PEER = NodeId.of("peer");

    @Test
    void requestTimesOutWhenPeerNeverReplies() throws Exception {
        int port = freePort();
        NettyRaftServer server = new NettyRaftServer(port, new NeverReplyService());
        server.start();
        NettyRaftTransport transport = new NettyRaftTransport(NodeId.of("self"), clusterTo(port));
        try {
            CompletableFuture<RequestVoteResponse> f = transport.requestVote(PEER, vote(1), Duration.ofMillis(300));
            assertThatThrownBy(() -> f.get(2, TimeUnit.SECONDS)).hasCauseInstanceOf(TimeoutException.class);
        } finally {
            transport.close();
            server.close();
        }
    }

    @Test
    void reconnectsAfterPeerRestart() throws Exception {
        int port = freePort();
        try (NettyRaftTransport transport = new NettyRaftTransport(NodeId.of("self"), clusterTo(port))) {
            NettyRaftServer s1 = new NettyRaftServer(port, new GrantingService());
            s1.start();
            RequestVoteResponse r1 = transport.requestVote(PEER, vote(1), Duration.ofSeconds(2)).get(3, TimeUnit.SECONDS);
            assertThat(r1.getVoteGranted()).isTrue();
            s1.close();

            Thread.sleep(200); // 让客户端察觉断开

            NettyRaftServer s2 = new NettyRaftServer(port, new GrantingService());
            s2.start();
            RequestVoteResponse r2 = transport.requestVote(PEER, vote(2), Duration.ofSeconds(2)).get(3, TimeUnit.SECONDS);
            assertThat(r2.getVoteGranted()).as("重启后自动重连").isTrue();
            s2.close();
        }
    }

    // --- helpers --------------------------------------------------------------

    private static ClusterConfig clusterTo(int port) {
        Map<NodeId, Endpoint> peers = new LinkedHashMap<>();
        peers.put(PEER, new Endpoint("127.0.0.1", port));
        return new ClusterConfig(peers);
    }

    private static RequestVoteRequest vote(long term) {
        return RequestVoteRequest.newBuilder()
                .setTerm(term)
                .setCandidateId("self")
                .setLastLogIndex(0)
                .setLastLogTerm(0)
                .build();
    }

    private static int freePort() throws IOException {
        try (ServerSocket s = new ServerSocket(0)) {
            return s.getLocalPort();
        }
    }

    /** 永不回复（用于超时测试）。 */
    private static final class NeverReplyService implements RaftRpcService {
        @Override
        public CompletableFuture<RequestVoteResponse> handleRequestVote(RequestVoteRequest r) {
            return new CompletableFuture<>(); // 永不完成
        }

        @Override
        public CompletableFuture<AppendEntriesResponse> handleAppendEntries(AppendEntriesRequest r) {
            return new CompletableFuture<>();
        }

        @Override
        public CompletableFuture<InstallSnapshotResponse> handleInstallSnapshot(InstallSnapshotRequest r) {
            return new CompletableFuture<>();
        }

        @Override
        public void handleTimeoutNow(TimeoutNowRequest r) {
        }
    }

    /** 总是授票（用于重连测试）。 */
    private static final class GrantingService implements RaftRpcService {
        @Override
        public CompletableFuture<RequestVoteResponse> handleRequestVote(RequestVoteRequest r) {
            return CompletableFuture.completedFuture(RequestVoteResponse.newBuilder().setTerm(r.getTerm()).setVoteGranted(true).build());
        }

        @Override
        public CompletableFuture<AppendEntriesResponse> handleAppendEntries(AppendEntriesRequest r) {
            return CompletableFuture.completedFuture(AppendEntriesResponse.newBuilder().setTerm(r.getTerm()).setSuccess(true).build());
        }

        @Override
        public CompletableFuture<InstallSnapshotResponse> handleInstallSnapshot(InstallSnapshotRequest r) {
            return CompletableFuture.failedFuture(new UnsupportedOperationException());
        }

        @Override
        public void handleTimeoutNow(TimeoutNowRequest r) {
        }
    }
}
