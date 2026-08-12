package io.github.nitouge.skiff.raft.sim;

import com.google.protobuf.ByteString;
import io.github.nitouge.skiff.common.NodeId;
import io.github.nitouge.skiff.proto.gen.KvCommand;
import io.github.nitouge.skiff.proto.gen.KvOp;
import io.github.nitouge.skiff.raft.NotLeaderException;
import io.github.nitouge.skiff.raft.RaftNode;
import io.github.nitouge.skiff.raft.memory.InMemoryKvStateMachine;
import io.github.nitouge.skiff.testkit.LinearizabilityChecker.Op;
import io.github.nitouge.skiff.testkit.LinearizabilityChecker.OpType;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletionException;

/**
 * 折磨测试驱动器：在一个 {@link SimCluster} 上运行K个<b>闭环（closed-loop）客户端</b>，把每个操作记录为
 * 一段带call/return时刻的历史（喂给线性一致性检查器），并施加播种的nemesis（分区/丢包/延迟/重复/crash-restart）。
 * 同一seed完全可复现。
 *
 * <p><b>历史的合法性（避免假阳性）：</b>
 * <ul>
 *   <li>每个写用<b>全局唯一值</b>，故一个值至多对应一次逻辑写。
 *   <li>写经线性一致propose：成功ack → 记为确定写[call,ret]；失败/被crash丢弃 → 记为<b>不确定写</b>
 *       [call,∞]（可能已提交）。∞ 返回使其可被线性化到任意靠后位置——因值唯一，绝不会掩盖陈旧读。
 *   <li>读经线性一致ReadIndex（绝不陈旧）：成功 → 记[call,ret]读到的值；失败 → 丢弃（读无副作用）。
 *   <li>收尾时<b>丢弃未被任何读观测到的不确定写</b>（无人读到该唯一值 → 它提交与否都不影响任何读的线性化，
 *       丢弃是健全的，且大幅减小检查器搜索空间）。
 * </ul>
 *
 * <p><b>时间戳：用全局单调<em>事件序号</em>而非虚拟时钟（关键）。</b>虚拟时钟只在定时任务到期边界跳变，
 * 多个操作可能采样到<b>相同</b>时刻；检查器在相同时刻把call排在return之前（视作并发），会把真实的“写已ack再发起读”因果边降级为并发，
 * 从而<b>漏判</b>陈旧读。改用每次call/return捕获时自增的全局序号：单线程driver按真实（虚拟时间）发生序捕获，
 * 故序号是happens-before的线性扩展——并发由区间重叠保留、因果序严格保留、且同seed仍逐字节可复现。
 */
final class SimChaos {

    static final long AMBIGUOUS = Long.MAX_VALUE; // 不确定写的returnTime（可线性化到任意靠后位置）

    private final SimCluster cluster;
    private final Random rng;
    private final int keys;
    private final int maxDown;
    private final List<Client> clients = new ArrayList<>();
    private final List<Op> history = new ArrayList<>();
    private final List<String> events = new ArrayList<>(); // 时间线（nemesis动作）
    private int writeSeq;
    private int downCount;
    private long eventClock; // 全局单调事件序号（call/return时间戳，按发生序自增 → 绝不塌缩）

    /** 下一个事件时间戳（严格单调，故不同事件绝不共享时刻；保留并发=区间重叠、因果序=严格小于）。 */
    private long stamp() {
        return ++eventClock;
    }

    SimChaos(SimCluster cluster, long seed, int numClients, int keys, int maxDown) {
        this.cluster = cluster;
        this.rng = new Random(seed * 0x2545F4914F6CDD1DL + 0x9E3779B97F4A7C15L);
        this.keys = keys;
        this.maxDown = maxDown;
        NodeId leader = cluster.leader();
        for (int i = 0; i < numClients; i++) {
            clients.add(new Client("c" + i, leader)); // 初始都指向当前leader
        }
    }

    private static final class Client {
        final String id;
        NodeId preferred; // 上次成功/被提示的leader
        PendingOp pending; // null = 空闲

        Client(String id, NodeId preferred) {
            this.id = id;
            this.preferred = preferred;
        }
    }

    private static final class PendingOp {
        final boolean write;
        final String key;
        final String value; // write的唯一值；read为null
        final long callTime;
        final NodeId target;
        boolean recorded;

        PendingOp(boolean write, String key, String value, long callTime, NodeId target) {
            this.write = write;
            this.key = key;
            this.value = value;
            this.callTime = callTime;
            this.target = target;
        }
    }

    // ---- 驱动 ----------------------------------------------------------------

    /** 一个步：空闲客户端各发起一个操作，推进虚拟时间，期间到达的完成由whenComplete回调记录。 */
    void tick(Duration stepDuration) {
        for (Client c : clients) {
            if (c.pending == null) {
                issue(c);
            }
        }
        cluster.advance(stepDuration);
    }

    private void issue(Client c) {
        List<String> live = cluster.liveNodeIds();
        if (live.isEmpty()) {
            return; // 无在线节点（理论上不会发生）
        }
        NodeId target = (c.preferred != null && !cluster.isDown(c.preferred.value()))
                        ? c.preferred
                        : NodeId.of(live.get(rng.nextInt(live.size())));
        String key = "k" + rng.nextInt(keys);
        long callTime = stamp();
        boolean write = rng.nextInt(100) < 60; // 60%写/40%读
        RaftNode node = cluster.node(target.value());
        if (write) {
            String value = "v" + (++writeSeq);
            PendingOp p = new PendingOp(true, key, value, callTime, target);
            c.pending = p;
            node.propose(set(key, value)).whenComplete((idx, err) -> onDone(c, p, err, null));
        } else {
            PendingOp p = new PendingOp(false, key, null, callTime, target);
            c.pending = p;
            InMemoryKvStateMachine sm = (InMemoryKvStateMachine) node.stateMachine();
            node.read(() -> readValue(sm, key)).whenComplete((val, err) -> onDone(c, p, err, val));
        }
    }

    /** 操作完成（在driver线程上，advance期间）：记录历史项并释放该客户端。 */
    private void onDone(Client c, PendingOp p, Throwable err, String readValue) {
        if (p.recorded) {
            return;
        }
        p.recorded = true;
        long ret = stamp();
        if (p.write) {
            if (err == null) {
                history.add(Op.write(c.id, p.key, p.value, p.callTime, ret)); // 确定写
                c.preferred = p.target;
            } else {
                history.add(Op.write(c.id, p.key, p.value, p.callTime, AMBIGUOUS)); // 不确定写
                redirect(c, err);
            }
        } else {
            if (err == null) {
                history.add(Op.read(c.id, p.key, readValue, p.callTime, ret)); // 线性一致读
                c.preferred = p.target;
            } else {
                redirect(c, err); // 读失败：丢弃
            }
        }
        c.pending = null;
    }

    private void redirect(Client c, Throwable err) {
        Throwable cause = err instanceof CompletionException ? err.getCause() : err;
        if (cause instanceof NotLeaderException nle && nle.leaderHint() != null) {
            c.preferred = nle.leaderHint();
        }
    }

    private static String readValue(InMemoryKvStateMachine sm, String key) {
        return sm.get(ByteString.copyFromUtf8(key)).map(ByteString::toStringUtf8).orElse(null);
    }

    // ---- nemesis -------------------------------------------------------------

    /**
     * 播种的随机nemesis：每 {@code healPeriod} 步强制恢复（愈合分区、清故障、重启全部crash节点）以让在途操作完成、积累确定历史项；
     * 其余步按 {@code faultProb} 注入一个随机故障。crash数受 {@code maxDown} 约束以保留多数派。
     */
    void randomNemesis(int step, int healPeriod, double faultProb) {
        if (step % healPeriod == 0) {
            cluster.heal();
            cluster.clearFaults();
            for (String id : cluster.allNodeIds()) {
                if (cluster.isDown(id)) {
                    cluster.restart(id);
                }
            }
            downCount = 0;
            events.add(step + ": HEAL+RESTART-ALL");
            return;
        }
        if (rng.nextDouble() >= faultProb) {
            return;
        }
        switch (rng.nextInt(4)) {
            case 0 -> {
                List<String> live = cluster.liveNodeIds();
                List<String> a = new ArrayList<>();
                List<String> b = new ArrayList<>();
                for (String id : live) {
                    (rng.nextBoolean() ? a : b).add(id);
                }
                if (!a.isEmpty() && !b.isEmpty()) {
                    cluster.partition(a, b);
                    events.add(step + ": PARTITION " + a + " | " + b);
                }
            }
            case 1 -> {
                cluster.heal();
                events.add(step + ": HEAL");
            }
            case 2 -> {
                double drop = 0.1 + rng.nextDouble() * 0.2;
                double dup = rng.nextDouble() * 0.1;
                Duration delay = Duration.ofMillis(20 + rng.nextInt(60));
                cluster.setFaults(drop, dup, delay);
                events.add(step + ": FAULTS drop=" + fmt(drop) + " dup=" + fmt(dup) + " delay=" + delay.toMillis() + "ms");
            }
            case 3 -> {
                List<String> live = cluster.liveNodeIds();
                if (downCount < maxDown && live.size() > 2) {
                    String victim = live.get(rng.nextInt(live.size()));
                    cluster.crash(victim);
                    downCount++;
                    events.add(step + ": CRASH " + victim);
                } else {
                    List<String> crashed = new ArrayList<>();
                    for (String id : cluster.allNodeIds()) {
                        if (cluster.isDown(id)) {
                            crashed.add(id);
                        }
                    }
                    if (!crashed.isEmpty()) {
                        String v = crashed.get(rng.nextInt(crashed.size()));
                        cluster.restart(v);
                        downCount--;
                        events.add(step + ": RESTART " + v);
                    }
                }
            }
            default -> {
                // 不会发生
            }
        }
    }

    /** 完全恢复并让集群静默：愈合、清故障、重启全部crash节点，给足时间重选举 + 复制 + 追平。 */
    void settle(Duration budget) {
        cluster.heal();
        cluster.clearFaults();
        for (String id : cluster.allNodeIds()) {
            if (cluster.isDown(id)) {
                cluster.restart(id);
            }
        }
        downCount = 0;
        cluster.advance(budget);
    }

    /** 收尾历史：未完成的在途操作 → 写记为不确定[call,∞]、读丢弃；再丢弃未被任何读观测的不确定写。 */
    List<Op> finalizeHistory() {
        for (Client c : clients) {
            PendingOp p = c.pending;
            if (p != null && !p.recorded) {
                p.recorded = true;
                if (p.write) {
                    history.add(Op.write(c.id, p.key, p.value, p.callTime, AMBIGUOUS));
                }
                c.pending = null;
            }
        }
        Set<String> observed = new HashSet<>();
        for (Op o : history) {
            if (o.type() == OpType.READ && o.value() != null) {
                observed.add(o.value());
            }
        }
        history.removeIf(
                o ->
                        o.type() == OpType.WRITE
                                && o.returnTime() == AMBIGUOUS
                                && !observed.contains(o.value()));
        return history;
    }

    List<String> events() {
        return events;
    }

    /** 历史统计（确定写/不确定写/读），便于断言历史足够丰富。 */
    String summary() {
        long writes = history.stream().filter(o -> o.type() == OpType.WRITE).count();
        long ambiguous = history.stream().filter(o -> o.type() == OpType.WRITE && o.returnTime() == AMBIGUOUS).count();
        long reads = history.stream().filter(o -> o.type() == OpType.READ).count();
        return "ops=" + history.size() + " (writes=" + writes + ", ambiguous=" + ambiguous + ", reads=" + reads + ")";
    }

    private static byte[] set(String key, String value) {
        return KvCommand.newBuilder()
                .setOp(KvOp.SET)
                .setKey(ByteString.copyFromUtf8(key))
                .setValue(ByteString.copyFromUtf8(value))
                .build()
                .toByteArray();
    }

    private static String fmt(double d) {
        return String.format(java.util.Locale.ROOT, "%.2f", d);
    }
}
