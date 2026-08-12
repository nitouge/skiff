package io.github.nitouge.skiff.raft.memory;

import io.github.nitouge.skiff.common.NodeId;
import io.github.nitouge.skiff.proto.gen.AppendEntriesRequest;
import io.github.nitouge.skiff.proto.gen.AppendEntriesResponse;
import io.github.nitouge.skiff.proto.gen.InstallSnapshotRequest;
import io.github.nitouge.skiff.proto.gen.InstallSnapshotResponse;
import io.github.nitouge.skiff.proto.gen.RequestVoteRequest;
import io.github.nitouge.skiff.proto.gen.RequestVoteResponse;
import io.github.nitouge.skiff.proto.gen.TimeoutNowRequest;
import io.github.nitouge.skiff.raft.RaftTransport;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;

/**
 * 未接线的 {@link RaftTransport}——便捷构造的RaftNode（引导占位/单节点）使用它。单节点不向任何peer发送RPC，
 * 因此它从不被调用；真正的in-JVM {@code SimTransport}（测试）与 {@code NettyRaftTransport}才负责实际传输。
 */
public final class NoOpRaftTransport implements RaftTransport {

    // 请求/响应类RPC返回failed future而非挂起：误把它用于多节点时立即失败暴露问题，而非静默卡住。
    private static <T> CompletableFuture<T> unsupported() {
        return CompletableFuture.failedFuture(
                new UnsupportedOperationException("no transport configured (single-node / bootstrap)"));
    }

    @Override
    public CompletableFuture<RequestVoteResponse> requestVote(NodeId target, RequestVoteRequest request, Duration timeout) {
        return unsupported();
    }

    @Override
    public CompletableFuture<AppendEntriesResponse> appendEntries(NodeId target, AppendEntriesRequest request, Duration timeout) {
        return unsupported();
    }

    @Override
    public CompletableFuture<InstallSnapshotResponse> installSnapshot(NodeId target, InstallSnapshotRequest request, Duration timeout) {
        return unsupported();
    }

    @Override
    public void sendTimeoutNow(NodeId target, TimeoutNowRequest request) {
        // no-op
    }

    @Override
    public void close() {
        // no-op
    }
}
