package io.github.nitouge.skiff.statemachine;

import com.google.protobuf.ByteString;
import io.github.nitouge.skiff.common.NodeId;
import io.github.nitouge.skiff.proto.gen.KvCommand;
import io.github.nitouge.skiff.proto.gen.KvOp;
import io.github.nitouge.skiff.proto.gen.KvResult;
import io.github.nitouge.skiff.proto.gen.ResultStatus;
import io.github.nitouge.skiff.raft.ClientRpcService;
import io.github.nitouge.skiff.raft.NotLeaderException;
import io.github.nitouge.skiff.raft.RaftNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

/**
 * 把客户端 {@link KvCommand} 接到Raft上：写经 {@link RaftNode#propose} 复制提交；读（GET）为
 * <b>leader本地读</b>（ReadIndex实现线性一致）；非leader一律返回 {@code RESULT_NOT_LEADER} +
 * leaderHint，由客户端redirect-not-proxy重试。
 */
public final class KvCommandService implements ClientRpcService {

    private static final Logger log = LoggerFactory.getLogger(KvCommandService.class);

    private final RaftNode node;

    private final KvStateMachine stateMachine;

    public KvCommandService(RaftNode node, KvStateMachine stateMachine) {
        this.node = node;
        this.stateMachine = stateMachine;
    }

    @Override
    public CompletableFuture<KvResult> handleClientCommand(KvCommand command) {
        if (log.isDebugEnabled()) {
            log.debug("client cmd op={} keyLen={} clientId={} reqId={}",
                    command.getOp(), command.getKey().size(),
                    command.getClientId(), command.getRequestId());
        }

        if (command.getOp() == KvOp.GET) {
            // 线性一致读（ReadIndex）：在确认leadership + 状态追平后于调度线程本地读；
            // 非leader以NotLeaderException失败 → 映射为NOT_LEADER+hint让客户端redirect。
            return node.read(
                    () -> {
                        Optional<byte[]> value = stateMachine.get(command.getKey().toByteArray());
                        return KvResult.newBuilder()
                                .setStatus(ResultStatus.RESULT_OK)
                                .setFound(value.isPresent())
                                .setValue(value.map(ByteString::copyFrom).orElse(ByteString.EMPTY))
                                .build();

                    }).exceptionally(
                    err -> {
                        Throwable cause = (err instanceof CompletionException && err.getCause() != null) ? err.getCause() : err;
                        if (cause instanceof NotLeaderException nl) {
                            return notLeader(nl.leaderHint());
                        }
                        return KvResult.newBuilder()
                                .setStatus(ResultStatus.RESULT_ERROR)
                                .setError(String.valueOf(cause.getMessage()))
                                .build();
                    });
        }

        // 写：proposeForResult会等apply完成后带着apply的字节结果完成future，
        // 必须用它而不是propose()（后者只返回index，丢掉了INCR的新值、SETNX/DEL的0/1）。
        return node.proposeForResult(command.toByteArray())
                .handle(
                        (result, err) -> {
                            if (err == null) {
                                Object applyValue = result.value();
                                byte[] value = applyValue instanceof byte[] b ? b : new byte[0];
                                return KvResult.newBuilder()
                                        .setStatus(ResultStatus.RESULT_OK)
                                        .setValue(ByteString.copyFrom(value))
                                        .build();
                            }
                            Throwable cause = (err instanceof CompletionException && err.getCause() != null) ? err.getCause() : err;
                            if (cause instanceof NotLeaderException notLeader) {
                                return notLeader(notLeader.leaderHint());
                            }
                            return KvResult.newBuilder()
                                    .setStatus(ResultStatus.RESULT_ERROR)
                                    .setError(String.valueOf(cause.getMessage()))
                                    .build();
                        }
                );
    }

    private static KvResult notLeader(NodeId leaderHint) {
        KvResult.Builder b = KvResult.newBuilder().setStatus(ResultStatus.RESULT_NOT_LEADER);
        if (leaderHint != null) {
            b.setLeaderHint(leaderHint.value());
        }
        return b.build();
    }
}
