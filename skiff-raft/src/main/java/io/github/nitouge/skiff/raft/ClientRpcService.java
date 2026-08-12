package io.github.nitouge.skiff.raft;

import io.github.nitouge.skiff.proto.gen.KvCommand;
import io.github.nitouge.skiff.proto.gen.KvResult;

import java.util.concurrent.CompletableFuture;

/**
 * 入站客户端命令处理器。由skiff-statemachine的 {@code KvCommandService} 实现（写经Raft propose、
 * 读为leader本地、非leader则返回NOT_LEADER + leaderHint），并由skiff-server注入到 {@code
 * NettyRaftServer}——与 {@link RaftRpcService} 一样，保持 {@code rpc → raft} 无环。
 */
public interface ClientRpcService {

    /**
     * 处理一条客户端命令。写在commit+apply后完成future，读返回当前值。leadership等可恢复情形以
     * 带状态码的 {@link KvResult}（如 {@code RESULT_NOT_LEADER}+leaderHint）<b>正常返回</b>，而非异常完成。
     */
    CompletableFuture<KvResult> handleClientCommand(KvCommand command);
}
