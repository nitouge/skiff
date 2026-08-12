package io.github.nitouge.skiff.raft;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.nitouge.skiff.common.ClusterConfig;
import io.github.nitouge.skiff.common.Endpoint;
import io.github.nitouge.skiff.common.NodeId;
import io.github.nitouge.skiff.proto.gen.RequestVoteRequest;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import org.junit.jupiter.api.Test;

/**
 * 回归：入站RPC若在 {@link RaftNode#start()} 之前到达（调度器尚未启动），handle*必须以
 * 异常<b>完成future</b>，而非向调用线程同步抛出——否则会撕裂Netty连接。
 */
class RaftNodePreStartTest {

    @Test
    void handleRpcBeforeStartCompletesFutureExceptionally() {
        Map<NodeId, Endpoint> peers = new LinkedHashMap<>();
        peers.put(NodeId.of("n1"), new Endpoint("127.0.0.1", 7001));
        RaftNode node = new RaftNode(NodeId.of("n1"), new ClusterConfig(peers)); // 未start

        CompletableFuture<?> future = node.handleRequestVote(
                RequestVoteRequest.newBuilder()
                        .setTerm(1)
                        .setCandidateId("n2")
                        .build()
        );
        assertThat(future).isCompletedExceptionally();
    }
}
