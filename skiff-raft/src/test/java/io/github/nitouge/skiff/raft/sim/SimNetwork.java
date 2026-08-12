package io.github.nitouge.skiff.raft.sim;

import io.github.nitouge.skiff.common.NodeId;
import io.github.nitouge.skiff.raft.RaftRpcService;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;

/**
 * 进程内（in-JVM）确定性网络：把节点间RPC经共享 {@link SimScheduler} 路由到目标节点的
 * {@link RaftRpcService}，并支持<b>故障注入</b>——起用 {@link #partition} 隔离链路、{@link #heal}
 * 复原；折磨测试再叠加按消息的 <b>drop / delay(reorder) / duplicate</b>（由播种的 {@link Random} 决定，
 * 故同seed完全可复现）+ 节点 <b>crash</b>（{@link #disconnect} 把宕机节点从路由表摘除，恢复时重新注册）。
 * 每个节点持有一个 {@link SimTransport} 视图，携带自身id以便按 (from,to) 判断链路是否被切断。
 *
 * <p>被分区/丢弃切断的请求/响应表现为“future永不完成”——发送方收不到响应（恰是分区/丢包的语义）；
 * Raft靠下一轮心跳重发自然续传，故丢包只是延缓而不破坏正确性。
 */
final class SimNetwork {

    /** 按消息故障概率与最大延迟（纳秒）；全0 = 无故障（默认）。 */
    record Faults(double dropProb, double duplicateProb, long maxDelayNanos) {
        static final Faults NONE = new Faults(0, 0, 0);

        boolean any() {
            return dropProb > 0 || duplicateProb > 0 || maxDelayNanos > 0;
        }
    }

    private final SimScheduler scheduler;
    private final Map<NodeId, RaftRpcService> nodes = new HashMap<>();
    private final Set<String> blockedLinks = new HashSet<>(); // "from->to"
    private final Set<NodeId> down = new HashSet<>(); // 宕机（crash）的节点：所有收发都丢弃
    private final Random faultRandom;
    private Faults faults = Faults.NONE;

    SimNetwork(SimScheduler scheduler) {
        this(scheduler, 0L);
    }

    SimNetwork(SimScheduler scheduler, long faultSeed) {
        this.scheduler = scheduler;
        this.faultRandom = new Random(faultSeed);
    }

    void register(NodeId id, RaftRpcService node) {
        nodes.put(id, node);
    }

    /** 设置按消息故障注入参数（折磨测试用）。 */
    void setFaults(Faults f) {
        this.faults = f == null ? Faults.NONE : f;
    }

    /** 切断 {@code groupA} 与 {@code groupB} 之间的双向链路（其余链路不受影响）。 */
    void partition(Set<NodeId> groupA, Set<NodeId> groupB) {
        for (NodeId a : groupA) {
            for (NodeId b : groupB) {
                blockedLinks.add(key(a, b));
                blockedLinks.add(key(b, a));
            }
        }
    }

    /** 复原所有被切断的链路（不影响crash的节点）。 */
    void heal() {
        blockedLinks.clear();
    }

    /** 标记节点宕机：其所有入站/出站消息一律丢弃（模拟crash）。 */
    void disconnect(NodeId id) {
        down.add(id);
    }

    /** 取消宕机标记（restart后重新可达）。 */
    void reconnect(NodeId id) {
        down.remove(id);
    }

    boolean isDown(NodeId id) {
        return down.contains(id);
    }

    private boolean isBlocked(NodeId from, NodeId to) {
        return down.contains(from) || down.contains(to) || blockedLinks.contains(key(from, to));
    }

    private static String key(NodeId from, NodeId to) {
        return from.value() + "->" + to.value();
    }

    <T> CompletableFuture<T> route(NodeId from, NodeId to, Function<RaftRpcService, CompletableFuture<T>> call) {
        CompletableFuture<T> result = new CompletableFuture<>();
        if (isBlocked(from, to)) {
            return result; // 请求被分区/宕机丢弃：future永不完成
        }
        if (faults.any() && faultRandom.nextDouble() < faults.dropProb) {
            return result; // 丢包：future永不完成（leader下一轮心跳重发）
        }
        deliver(from, to, call, result);
        if (faults.any() && faultRandom.nextDouble() < faults.duplicateProb) {
            // 重复投递：Raft对重复RPC幂等（投票/AppendEntries/InstallSnapshot均可安全重放）。
            deliver(from, to, call, new CompletableFuture<>());
        }
        return result;
    }

    /** 投递一条消息（可能带随机延迟以制造乱序）；响应在(to,from)仍连通时回填发起方future。 */
    private <T> void deliver(NodeId from, NodeId to,
                             Function<RaftRpcService, CompletableFuture<T>> call,
                             CompletableFuture<T> result) {
        Runnable task =
                () -> {
                    RaftRpcService dst = nodes.get(to);
                    if (dst == null || isBlocked(from, to)) {
                        return; // 投递时刻目标已宕机/被分区：丢弃（发起方future永不完成）
                    }
                    call.apply(dst)
                            .whenComplete(
                                    (value, err) -> {
                                        if (isBlocked(to, from)) {
                                            return; // 响应被分区/宕机丢弃
                                        }
                                        if (err != null) {
                                            result.completeExceptionally(err);
                                        } else {
                                            result.complete(value);
                                        }
                                    });
                };
        long delay = faults.any() && faults.maxDelayNanos > 0
                ? (long) (faultRandom.nextDouble() * faults.maxDelayNanos)
                : 0;
        if (delay > 0) {
            scheduler.schedule(task, delay); // 延迟投递 → 与其它消息乱序（reorder）
        } else {
            scheduler.execute(task);
        }
    }
}
