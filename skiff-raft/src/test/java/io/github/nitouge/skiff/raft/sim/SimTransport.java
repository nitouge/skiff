package io.github.nitouge.skiff.raft.sim;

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
 * 单个节点在 {@link SimNetwork} 上的出站视图：携带自身 {@code self} id，把每次RPC交给网络按 (self,target)
 * 路由（从而可被分区切断）。这是{@code NettyRaftTransport} 的确定性in-JVM对应物。
 */
final class SimTransport implements RaftTransport {

    private final SimNetwork network;
    private final NodeId self;

    SimTransport(SimNetwork network, NodeId self) {
        this.network = network;
        this.self = self;
    }

    @Override
    public CompletableFuture<RequestVoteResponse> requestVote(
            NodeId target, RequestVoteRequest request, Duration timeout) {
        return network.route(self, target, dst -> dst.handleRequestVote(request));
    }

    @Override
    public CompletableFuture<AppendEntriesResponse> appendEntries(
            NodeId target, AppendEntriesRequest request, Duration timeout) {
        return network.route(self, target, dst -> dst.handleAppendEntries(request));
    }

    @Override
    public CompletableFuture<InstallSnapshotResponse> installSnapshot(
            NodeId target, InstallSnapshotRequest request, Duration timeout) {
        return network.route(self, target, dst -> dst.handleInstallSnapshot(request));
    }

    @Override
    public void sendTimeoutNow(NodeId target, TimeoutNowRequest request) {
        // leadership transfer（fire-and-forget；分区时被丢弃）。
        network.route(
                self,
                target,
                dst -> {
                    dst.handleTimeoutNow(request);
                    return CompletableFuture.completedFuture(null);
                });
    }

    @Override
    public void close() {
        // no-op
    }
}
