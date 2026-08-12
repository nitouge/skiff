package io.github.nitouge.skiff.raft.sim;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

import com.google.protobuf.ByteString;
import io.github.nitouge.skiff.common.NodeId;
import io.github.nitouge.skiff.proto.gen.KvCommand;
import io.github.nitouge.skiff.proto.gen.KvOp;
import io.github.nitouge.skiff.raft.RaftTiming;
import io.github.nitouge.skiff.raft.memory.InMemoryKvStateMachine;
import io.github.nitouge.skiff.testkit.LinearizabilityChecker;
import io.github.nitouge.skiff.testkit.LinearizabilityChecker.Op;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;

/**
 * 验收标准（确定性sim折磨测试）：在<b>组合的分区 + 丢包/延迟/重复 + crash-restart + 并发客户端</b>
 * （外加成员变更）下长时间随机化运行，复用线性一致性检查器，断言：
 *
 * <ul>
 *   <li><b>零线性一致性违例</b>：所有客户端操作构成的历史存在合法线性化（写恒接受、读须读到当时状态值）。
 *   <li><b>无已提交写丢失 + 收敛</b>：愈合静默后全体在线节点状态机逐字节收敛、恰好一个leader、不变量成立。
 *   <li><b>可复现</b>：同一seed逐字节复现同一历史（失败可经 {@link RaftStateDumper} 转储并按seed重放）。
 * </ul>
 *
 * <p>历史记录的健全性见 {@link SimChaos}（唯一写值 + 不确定写记为 [call,∞] + 丢弃未观测的不确定写 → 绝不
 * 产生假阳性，同时保留发现真实stale-read/丢失写的能力）。OS层故障（clumsy/防火墙、kill JVM）非确定、与
 * Windows强相关，不进确定性sim——其等价物由sim nemesis（分区=链路切断、crash=摘除+易失态丢失）覆盖。
 */
class SimChaosTortureTest {

    private static final RaftTiming TIMING = RaftTiming.defaults();
    private static final long[] SEEDS = {1L, 2L, 3L, 7L, 11L, 42L};

    @Test
    void linearizableUnderPartitionsCrashesAndMessageFaults() {
        for (long seed : SEEDS) {
            runTorture(seed);
        }
    }

    private void runTorture(long seed) {
        try (SimCluster cluster = SimCluster.of(seed, TIMING, "n1", "n2", "n3", "n4", "n5")) {
            cluster.start();
            cluster.advanceUntilLeader(Duration.ofSeconds(2));

            SimChaos chaos = new SimChaos(cluster, seed, 4, 3, 2); // 4 clients, 3 keys, ≤2 crashed (保留多数派)
            int steps = 80;
            int healPeriod = 16; // 每~640ms强制恢复一次 → 在途操作完成、积累确定历史
            for (int step = 0; step < steps; step++) {
                chaos.randomNemesis(step, healPeriod, 0.6);
                chaos.tick(Duration.ofMillis(40));
            }
            chaos.settle(Duration.ofSeconds(6)); // 全愈合 + 重启 + 给足重选举/复制/追平时间

            List<Op> history = chaos.finalizeHistory();
            assertStrictTimestamps(history); // 时间戳绝不塌缩 → 因果序严格保留（修复确认的漏判finding）
            assertLinearizable(cluster, history, chaos, seed);
            assertConvergedAndSingleLeader(cluster, history, chaos, seed);
            assertThat(history.size())
                    .as("seed " + seed + " 历史应足够丰富 (" + chaos.summary() + ")")
                    .isGreaterThan(15);
        }
    }

    /**
     * 成员变更 + 故障 + 并发客户端组合：calm中3→5扩容、chaos（分区+丢包+crash）下持续流量、再calm中5→3缩容，
     * 全程线性一致、收尾收敛。（“变更恰好撞上分区”的极端情形隔离-续接测试覆盖。）
     */
    @Test
    void linearizableAcrossMembershipChangesUnderFaults() {
        long seed = 9L;
        try (SimCluster cluster = SimCluster.of(seed, TIMING, "n1", "n2", "n3")) {
            cluster.start();
            cluster.advanceUntilLeader(Duration.ofSeconds(2));
            SimChaos chaos = new SimChaos(cluster, seed, 3, 2, 1);

            // 基线流量。
            tick(chaos, 8);

            // calm中扩容3→4→5（成员变更前置条件需leader当前term已提交、上一配置已提交，calm下稳定满足）。
            grow(cluster, chaos, "n4");
            grow(cluster, chaos, "n5");

            // chaos：分区 + 丢包 + 一次crash-restart，持续客户端流量。
            cluster.setFaults(0.15, 0.05, Duration.ofMillis(30));
            cluster.partition(List.of("n1", "n2"), List.of("n3", "n4", "n5"));
            tick(chaos, 12);
            cluster.heal();
            tick(chaos, 4);
            cluster.crash(majorityVoterOtherThanLeader(cluster));
            tick(chaos, 8);
            cluster.clearFaults();
            tick(chaos, 6);

            // calm中缩容5→3。
            chaos.settle(Duration.ofSeconds(3));
            shrink(cluster, chaos);
            shrink(cluster, chaos);

            chaos.settle(Duration.ofSeconds(6));
            List<Op> history = chaos.finalizeHistory();
            assertLinearizable(cluster, history, chaos, seed);
            // 收敛只在<b>当前投票者</b>上断言（被移除的旧成员可能落后）。
            assertVotersConverged(cluster, history, chaos, seed);
            cluster.assertInvariants();
            assertThat(cluster.leaderCount()).isEqualTo(1L);
            assertThat(history.size()).as("历史足够丰富 (" + chaos.summary() + ")").isGreaterThan(15);
        }
    }

    /**
     * <b>证伪器自证（不可或缺）</b>：证明本折磨框架确实能<b>抓到</b>线性一致性违例，而非空过。在被隔离的旧leader
     * 上做一次STALE读（{@code onLoop}，非线性一致）会读到旧值，与新leader的已提交写构成无法线性化的历史——
     * 经同一记录 + 检查路径必须被标记为违例。（生产路径用 {@code node.read} 的ReadIndex，故绝不产生此类陈旧读。）
     */
    @Test
    void staleReadFromIsolatedOldLeaderIsCaughtByChecker() {
        try (SimCluster cluster = SimCluster.of(1L, TIMING, "n1", "n2", "n3")) {
            cluster.start();
            cluster.advanceUntilLeader(Duration.ofSeconds(2));
            String oldLeader = cluster.leader().value();
            List<String> followers = Stream.of("n1", "n2", "n3").filter(id -> !id.equals(oldLeader)).toList();

            // W(x,1) 经旧leader提交。
            long c1 = cluster.nowNanos();
            cluster.propose(oldLeader, set("x", "1"));
            cluster.advance(Duration.ofMillis(200));
            long r1 = cluster.nowNanos();

            // 隔离旧leader → 多数派选出新leader → W(x,2)提交。
            cluster.partition(List.of(oldLeader), followers);
            cluster.advance(Duration.ofSeconds(1));
            NodeId newLeader = cluster.leader();
            assertThat(newLeader).isNotNull();
            assertThat(newLeader.value()).as("新leader在多数派一侧").isNotEqualTo(oldLeader);
            long c2 = cluster.nowNanos();
            cluster.node(newLeader.value()).propose(set("x", "2"));
            cluster.advance(Duration.ofMillis(300));
            long r2 = cluster.nowNanos();

            // 在被隔离旧leader上做STALE读（onLoop）→ 读到旧值"1"。读的call必须<b>严格晚于</b> W(x,2)的
            // return，否则二者并发、读到旧值反而合法（线性化为R在W2之前）。
            cluster.advance(Duration.ofMillis(50));
            long c3 = cluster.nowNanos();
            CompletableFuture<String> stale = cluster.node(oldLeader).onLoop(() -> staleValue(cluster, oldLeader, "x"));
            cluster.drain();
            long r3 = cluster.nowNanos();
            String staleValue = stale.getNow(null);
            assertThat(staleValue).as("被隔离旧leader读到陈旧值").isEqualTo("1");

            List<Op> history =
                    List.of(
                            Op.write("w", "x", "1", c1, r1),
                            Op.write("w", "x", "2", c2, r2),
                            Op.read("r", "x", staleValue, c3, r3));
            assertThat(LinearizabilityChecker.check(history).linearizable())
                    .as("陈旧读应被标记为违例——证明折磨框架能抓到真实bug")
                    .isFalse();
        }
    }

    /** 可复现性：同一seed逐字节复现同一历史（失败可按seed重放）。 */
    @Test
    void sameSeedReproducesIdenticalHistory() {
        long seed = 3L;
        String first = runAndSerialize(seed);
        String second = runAndSerialize(seed);
        assertThat(second).as("同一seed应复现逐字节一致的历史").isEqualTo(first);
    }

    private String runAndSerialize(long seed) {
        try (SimCluster cluster = SimCluster.of(seed, TIMING, "n1", "n2", "n3", "n4", "n5")) {
            cluster.start();
            cluster.advanceUntilLeader(Duration.ofSeconds(2));
            SimChaos chaos = new SimChaos(cluster, seed, 4, 3, 2);
            for (int step = 0; step < 50; step++) {
                chaos.randomNemesis(step, 16, 0.6);
                chaos.tick(Duration.ofMillis(40));
            }
            chaos.settle(Duration.ofSeconds(4));
            return serialize(chaos.finalizeHistory());
        }
    }

    // --- helpers --------------------------------------------------------------

    /**
     * 所有有限call/return时间戳互不相同——证明事件序号不塌缩，故“写已ack再发起读”的因果边被严格保留
     * （检查器绝不把真实顺序的操作误判为并发而漏掉陈旧读）。不确定写的∞ return不参与（可重复）。
     */
    private static void assertStrictTimestamps(List<Op> history) {
        Set<Long> seen = new HashSet<>();
        for (Op o : history) {
            assertThat(seen.add(o.callTime())).as("call时间戳唯一: " + o).isTrue();
            if (o.returnTime() != SimChaos.AMBIGUOUS) {
                assertThat(seen.add(o.returnTime())).as("return时间戳唯一: " + o).isTrue();
            }
        }
    }

    private static void assertLinearizable(SimCluster cluster, List<Op> history, SimChaos chaos, long seed) {
        LinearizabilityChecker.Result res = LinearizabilityChecker.check(history);
        if (!res.linearizable()) {
            fail(RaftStateDumper.dump("LINEARIZABILITY VIOLATION", seed, cluster, history, chaos.events()));
        }
    }

    private static void assertConvergedAndSingleLeader(
            SimCluster cluster, List<Op> history, SimChaos chaos, long seed) {
        try {
            cluster.assertInvariants();
            List<String> live = cluster.liveNodeIds();
            String ref = cluster.smDigest(live.get(0));
            for (String id : live) {
                assertThat(cluster.smDigest(id)).as("节点 " + id + " 收敛").isEqualTo(ref);
            }
            assertThat(cluster.leaderCount()).as("恰好一个leader").isEqualTo(1L);
        } catch (AssertionError e) {
            System.out.println(
                    RaftStateDumper.dump("POST-CHECK: " + e.getMessage(), seed, cluster, history, chaos.events()));
            throw e;
        }
    }

    private static void assertVotersConverged(SimCluster cluster, List<Op> history, SimChaos chaos, long seed) {
        try {
            NodeId leader = cluster.leader();
            assertThat(leader).as("应有一个leader").isNotNull();
            List<NodeId> voters = cluster.node(leader.value()).currentVoters();
            String ref = cluster.smDigest(leader.value());
            for (NodeId v : voters) {
                if (!cluster.isDown(v.value())) {
                    assertThat(cluster.smDigest(v.value())).as("投票者 " + v + " 收敛").isEqualTo(ref);
                }
            }
        } catch (AssertionError e) {
            System.out.println(
                    RaftStateDumper.dump("POST-CHECK: " + e.getMessage(), seed, cluster, history, chaos.events()));
            throw e;
        }
    }

    private static void tick(SimChaos chaos, int steps) {
        for (int i = 0; i < steps; i++) {
            chaos.tick(Duration.ofMillis(40));
        }
    }

    private static void grow(SimCluster cluster, SimChaos chaos, String id) {
        cluster.addNode(id);
        NodeId leader = cluster.leader();
        if (leader != null) {
            cluster.node(leader.value()).addServer(NodeId.of(id));
        }
        // 给leader追赶 + 提升CONFIG提交的时间，期间保持客户端流量。
        for (int i = 0; i < 20 && !cluster.node(cluster.leader().value()).currentVoters().contains(NodeId.of(id)); i++) {
            chaos.tick(Duration.ofMillis(40));
        }
    }

    private static void shrink(SimCluster cluster, SimChaos chaos) {
        NodeId leader = cluster.leader();
        List<NodeId> voters = cluster.node(leader.value()).currentVoters();
        // 移除一个非leader投票者，保持leader稳定。
        NodeId victim = voters.stream().filter(v -> !v.equals(leader)).findFirst().orElseThrow();
        cluster.node(leader.value()).removeServer(victim);
        for (int i = 0; i < 20 && cluster.node(cluster.leader().value()).currentVoters().contains(victim); i++) {
            chaos.tick(Duration.ofMillis(40));
        }
    }

    private static String majorityVoterOtherThanLeader(SimCluster cluster) {
        NodeId leader = cluster.leader();
        for (String id : cluster.liveNodeIds()) {
            if (leader == null || !id.equals(leader.value())) {
                return id;
            }
        }
        return cluster.liveNodeIds().get(0);
    }

    private static String staleValue(SimCluster cluster, String id, String key) {
        return ((InMemoryKvStateMachine) cluster.node(id).stateMachine())
                .get(ByteString.copyFromUtf8(key))
                .map(ByteString::toStringUtf8)
                .orElse(null);
    }

    private static byte[] set(String key, String value) {
        return KvCommand.newBuilder()
                .setOp(KvOp.SET)
                .setKey(ByteString.copyFromUtf8(key))
                .setValue(ByteString.copyFromUtf8(value))
                .build()
                .toByteArray();
    }

    private static String serialize(List<Op> history) {
        StringBuilder sb = new StringBuilder();
        for (Op o : history) {
            sb.append(o.process()).append(' ').append(o.type()).append(' ')
                    .append(o.key()).append('=').append(o.value())
                    .append(" [").append(o.callTime()).append("..")
                    .append(o.returnTime() == SimChaos.AMBIGUOUS ? "INF" : o.returnTime()).append("]\n");
        }
        return sb.toString();
    }
}
