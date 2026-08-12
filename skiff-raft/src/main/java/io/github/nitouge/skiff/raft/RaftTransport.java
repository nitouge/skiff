package io.github.nitouge.skiff.raft;

import io.github.nitouge.skiff.common.Endpoint;
import io.github.nitouge.skiff.common.NodeId;
import io.github.nitouge.skiff.proto.gen.AppendEntriesRequest;
import io.github.nitouge.skiff.proto.gen.AppendEntriesResponse;
import io.github.nitouge.skiff.proto.gen.InstallSnapshotRequest;
import io.github.nitouge.skiff.proto.gen.InstallSnapshotResponse;
import io.github.nitouge.skiff.proto.gen.RequestVoteRequest;
import io.github.nitouge.skiff.proto.gen.RequestVoteResponse;
import io.github.nitouge.skiff.proto.gen.TimeoutNowRequest;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

/**
 * 出站（outbound）Raft RPC。consensus核心调用它；它并不知道实现究竟是确定性的JVM内 {@code SimTransport}
 * （skiff-raft测试源码）还是 {@code NettyRaftTransport}（skiff-rpc）。
 * 如果sim测试在Netty上依然能通过，就说明这层抽象站得住脚。
 *
 * <p>{@code NodeId} 同时充当peer标识（不存在单独的 {@code PeerId} 类型）。Heartbeat以空的
 * {@link AppendEntriesRequest} 形式发送，并且总是会被ack（ReadIndex/lease需要这一点）。
 */
public interface RaftTransport extends AutoCloseable {

    CompletableFuture<RequestVoteResponse> requestVote(NodeId target, RequestVoteRequest request, Duration timeout);

    CompletableFuture<AppendEntriesResponse> appendEntries(NodeId target, AppendEntriesRequest request, Duration timeout);

    CompletableFuture<InstallSnapshotResponse> installSnapshot(NodeId target, InstallSnapshotRequest request, Duration timeout);

    /**
     * 触发领导权转移（leadership transfer）：fire-and-forget，无响应、无超时——区别于上面三个携带
     * {@code timeout} 并返回 {@link CompletableFuture} 的请求/响应RPC。投递失败（如分区）直接丢弃，
     * 转移失败由发起方靠后续选举超时兜底。
     */
    void sendTimeoutNow(NodeId target, TimeoutNowRequest request);

    /**
     * 更新可路由的peer endpoint表（运行时成员变更）：把 {@code peers}（NodeId → host:port）合并进传输层，
     * 使其能连接到运行时新增的节点。默认no-op——进程内 {@code SimTransport} 经SimNetwork路由、无需endpoint。
     * 由 {@link RaftNode} 在生效配置变化时用 {@code RaftCore.knownEndpoints()} 调用。
     */
    default void updatePeers(Map<NodeId, Endpoint> peers) {
        // 默认no-op
    }

    @Override
    void close();
}
