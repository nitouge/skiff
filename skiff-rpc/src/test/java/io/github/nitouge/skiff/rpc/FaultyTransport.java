package io.github.nitouge.skiff.rpc;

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
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * 包裹任意 {@link RaftTransport}（典型为 {@code NettyRaftTransport}）的<b>故障注入装饰器</b>：按播种的
 * {@link Random} 对每条出站RPC施加 <b>drop/delay(reorder)/duplicate</b>，用于真实网络之上的混沌测试。
 * 共识层对这些故障天然鲁棒——丢包/超时靠下一轮心跳重发续传、重复RPC幂等、乱序由prevLog一致性校验吸收，
 * 因此叠加适度故障后集群仍应选出leader、复制收敛（传输抽象在故障下的延伸验证）。
 *
 * <p>放在test源码：它是混沌测试基础设施（非生产路径）。其确定性sim对应物是 {@code SimNetwork} 的按消息故障。
 */
public final class FaultyTransport implements RaftTransport {

    /** 按消息故障：丢弃概率、重复概率、最大额外延迟（毫秒）；全0 = 透传。 */
    public record Faults(double dropProb, double duplicateProb, long maxDelayMillis) {
        public static final Faults NONE = new Faults(0, 0, 0);
    }

    private final RaftTransport delegate;
    private final Random rng;
    private volatile Faults faults;

    public FaultyTransport(RaftTransport delegate, long seed, Faults faults) {
        this.delegate = delegate;
        this.rng = new Random(seed);
        this.faults = faults == null ? Faults.NONE : faults;
    }

    public void setFaults(Faults f) {
        this.faults = f == null ? Faults.NONE : f;
    }

    @Override
    public CompletableFuture<RequestVoteResponse> requestVote(
            NodeId target, RequestVoteRequest request, Duration timeout) {
        return withFaults(() -> delegate.requestVote(target, request, timeout));
    }

    @Override
    public CompletableFuture<AppendEntriesResponse> appendEntries(
            NodeId target, AppendEntriesRequest request, Duration timeout) {
        return withFaults(() -> delegate.appendEntries(target, request, timeout));
    }

    @Override
    public CompletableFuture<InstallSnapshotResponse> installSnapshot(
            NodeId target, InstallSnapshotRequest request, Duration timeout) {
        return withFaults(() -> delegate.installSnapshot(target, request, timeout));
    }

    @Override
    public void sendTimeoutNow(NodeId target, TimeoutNowRequest request) {
        if (rng.nextDouble() < faults.dropProb()) {
            return; // 丢弃（fire-and-forget；leader转移放弃超时后会重试或放弃）
        }
        delegate.sendTimeoutNow(target, request);
        if (rng.nextDouble() < faults.duplicateProb()) {
            delegate.sendTimeoutNow(target, request);
        }
    }

    @Override
    public void close() {
        delegate.close();
    }

    /** 对一次RPC施加drop/delay/duplicate；返回首个发送对应的future（重复发送fire-and-forget）。 */
    private <T> CompletableFuture<T> withFaults(Supplier<CompletableFuture<T>> call) {
        if (rng.nextDouble() < faults.dropProb()) {
            return new CompletableFuture<>(); // 丢弃：future永不完成（caller超时或下一轮心跳重发）
        }
        CompletableFuture<T> primary = invoke(call);
        if (rng.nextDouble() < faults.duplicateProb()) {
            invoke(call); // 重复投递：接收方幂等处理
        }
        return primary;
    }

    private <T> CompletableFuture<T> invoke(Supplier<CompletableFuture<T>> call) {
        long delay = faults.maxDelayMillis() > 0 ? (long) (rng.nextDouble() * faults.maxDelayMillis()) : 0;
        if (delay <= 0) {
            return call.get();
        }
        CompletableFuture<T> result = new CompletableFuture<>();
        CompletableFuture.runAsync(
                        () -> {}, CompletableFuture.delayedExecutor(delay, TimeUnit.MILLISECONDS)
                )
                .thenRun(
                        () -> call.get()
                                .whenComplete(
                                        (v, e) -> {
                                            if (e != null) {
                                                result.completeExceptionally(e);
                                            } else {
                                                result.complete(v);
                                            }
                                        }
                                )
                );
        return result;
    }
}
