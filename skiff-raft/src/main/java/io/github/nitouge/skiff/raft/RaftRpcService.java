package io.github.nitouge.skiff.raft;

import io.github.nitouge.skiff.proto.gen.AppendEntriesRequest;
import io.github.nitouge.skiff.proto.gen.AppendEntriesResponse;
import io.github.nitouge.skiff.proto.gen.InstallSnapshotRequest;
import io.github.nitouge.skiff.proto.gen.InstallSnapshotResponse;
import io.github.nitouge.skiff.proto.gen.RequestVoteRequest;
import io.github.nitouge.skiff.proto.gen.RequestVoteResponse;
import io.github.nitouge.skiff.proto.gen.TimeoutNowRequest;

import java.util.concurrent.CompletableFuture;

/**
 * 入站（inbound）Raft RPC处理器。由 {@link RaftNode} 实现，并由skiff-server注入到 {@code NettyRaftServer} 中，
 * 这是保持 {@code rpc -> raft} 无环（acyclic）的接缝（raft永远不依赖rpc）。
 *
 * <p>调用方可在任意（如传输层I/O）线程上调用；实现会把请求转发到Raft单线程调度器处理，
 * 故返回的future在该线程上<b>异步</b>完成（绝不在调用线程内同步处理），以维护Raft状态单线程独占不变量。
 */
public interface RaftRpcService {

    /** 处理RequestVote；future异步完成。term落后等拒绝情形体现在响应字段里，而非异常。 */
    CompletableFuture<RequestVoteResponse> handleRequestVote(RequestVoteRequest request);

    /** 处理AppendEntries（含心跳）；future异步完成。日志冲突被拒同样体现在响应字段里。 */
    CompletableFuture<AppendEntriesResponse> handleAppendEntries(AppendEntriesRequest request);

    /** 处理InstallSnapshot的一个分块（可能多次调用直至done）；future异步完成。 */
    CompletableFuture<InstallSnapshotResponse> handleInstallSnapshot(InstallSnapshotRequest request);

    /** leadership transfer：被指定的目标收到后立即发起一次选举（绕过leader-stickiness）。fire-and-forget。 */
    void handleTimeoutNow(TimeoutNowRequest request);
}
