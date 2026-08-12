package io.github.nitouge.skiff.raft.sim;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

import com.google.protobuf.ByteString;
import io.github.nitouge.skiff.common.NodeId;
import io.github.nitouge.skiff.proto.gen.KvCommand;
import io.github.nitouge.skiff.proto.gen.KvOp;
import io.github.nitouge.skiff.raft.NotLeaderException;
import io.github.nitouge.skiff.raft.RaftNode;
import io.github.nitouge.skiff.raft.RaftTiming;
import io.github.nitouge.skiff.raft.memory.InMemoryKvStateMachine;
import io.github.nitouge.skiff.testkit.LinearizabilityChecker;
import io.github.nitouge.skiff.testkit.LinearizabilityChecker.Op;
import io.github.nitouge.skiff.testkit.LinearizabilityChecker.OpType;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CompletionException;
import org.junit.jupiter.api.Test;

/**
 * 加固——把<b>非幂等INCR在重试下的线性一致性</b>纳入确定性折磨 + LinearizabilityChecker
 * （补上audit指出的覆盖盲区：此前折磨只发幂等SET、寄存器模型无法表达INCR）。
 *
 * <p>闭环客户端持续INCR；分区/crash引发的leader变更使在途INCR失败 → 客户端用<b>同一</b>
 * {@code (client_id, request_id)} 重试（at-most-once会话去重保证最多apply 一次，{@link InMemoryKvStateMachine}
 * 已实现该去重并纳入快照）。每个逻辑INCR的区间为[首次发起, 最终成功]，记为一条 {@link Op#incr}。用
 * {@link LinearizabilityChecker#counterModel()} 断言：每个逻辑INCR恰好自增一次（双增 → 返回值跳变 → 无法线性化），
 * 且收尾时每个key的计数器恰等于其成功INCR 数。同一seed完全可复现。
 */
class SimIncrTortureM18Test {

    private static final RaftTiming TIMING = RaftTiming.defaults();
    private static final long[] SEEDS = {1L, 5L, 13L};

    @Test
    void nonIdempotentIncrIsLinearizableUnderRetriesAndLeaderChanges() {
        for (long seed : SEEDS) {
            runIncrTorture(seed);
        }
    }

    private void runIncrTorture(long seed) {
        try (SimCluster cluster = SimCluster.of(seed, TIMING, "n1", "n2", "n3")) {
            cluster.start();
            cluster.advanceUntilLeader(Duration.ofSeconds(2));

            IncrDriver driver = new IncrDriver(cluster, seed, 3, 2); // 3 clients, 2 keys
            int steps = 70;
            for (int step = 0; step < steps; step++) {
                nemesis(cluster, seed, step);
                driver.tick(Duration.ofMillis(40));
            }
            // 收尾：全愈合 + 重启，停止发起新逻辑INCR，把每个客户端在途的那个INCR重试到确定完成
            // （绝不留下歧义增量——否则历史会出现“已提交却未记录”的自增，构成假阳性）。
            cluster.heal();
            cluster.clearFaults();
            for (String id : cluster.allNodeIds()) {
                if (cluster.isDown(id)) {
                    cluster.restart(id);
                }
            }
            driver.drain(Duration.ofMillis(40), 400);

            List<Op> history = driver.history();
            LinearizabilityChecker.Result res = LinearizabilityChecker.check(history, LinearizabilityChecker.counterModel());
            if (!res.linearizable()) {
                fail("seed " + seed + " INCR非线性一致（疑似双增/丢增）: " + driver.summary());
            }
            long incrs = history.stream().filter(o -> o.type() == OpType.INCR).count();
            assertThat(incrs).as("seed " + seed + " 应记录足够多的INCR (" + driver.summary() + ")").isGreaterThan(10);
            driver.assertCountersMatchIncrementCount(); // 每个key的最终计数器 == 成功INCR数（绝不双增）
        }
    }

    /** 播种nemesis：周期性愈合让在途完成；其余步注入分区/单点crash-restart（保留多数派）以引发leader变更 + 重试。 */
    private static void nemesis(SimCluster cluster, long seed, int step) {
        Random rng = new Random(seed * 0x9E3779B97F4A7C15L + step);
        if (step % 14 == 0) {
            cluster.heal();
            cluster.clearFaults();
            for (String id : cluster.allNodeIds()) {
                if (cluster.isDown(id)) {
                    cluster.restart(id);
                }
            }
            return;
        }
        switch (rng.nextInt(4)) {
            case 0 -> {
                List<String> live = cluster.liveNodeIds();
                if (live.size() >= 2) {
                    cluster.partition(List.of(live.get(0)), live.subList(1, live.size())); // 隔离一个 → 多数派重选
                }
            }
            case 1 -> cluster.heal();
            case 2 -> {
                List<String> live = cluster.liveNodeIds();
                if (live.size() > 2) {
                    cluster.crash(live.get(rng.nextInt(live.size())));
                }
            }
            default -> {
                for (String id : cluster.allNodeIds()) {
                    if (cluster.isDown(id)) {
                        cluster.restart(id);
                        break;
                    }
                }
            }
        }
    }

    /** 闭环INCR驱动：每个客户端任一时刻至多一个在途逻辑INCR；失败则用同一reqId重试，成功才推进reqId。 */
    private static final class IncrDriver {
        private final SimCluster cluster;
        private final Random rng;
        private final int keys;
        private final List<Client> clients = new ArrayList<>();
        private final List<Op> history = new ArrayList<>();
        private final Map<String, Integer> recordedPerKey = new HashMap<>();
        private long eventClock;

        IncrDriver(SimCluster cluster, long seed, int numClients, int keys) {
            this.cluster = cluster;
            this.rng = new Random(seed * 0x2545F4914F6CDD1DL + 0x9E3779B97F4A7C15L);
            this.keys = keys;
            NodeId leader = cluster.leader();
            for (int i = 0; i < numClients; i++) {
                clients.add(new Client("c" + i, leader));
            }
        }

        private long stamp() {
            return ++eventClock;
        }

        void tick(Duration step) {
            for (Client c : clients) {
                pump(c, false);
            }
            cluster.advance(step);
        }

        /** 收尾：停发新逻辑INCR，仅把在途的重试到完成，直到全体空闲或超出迭代上限。 */
        void drain(Duration step, int maxIters) {
            for (int i = 0; i < maxIters; i++) {
                boolean anyActive = false;
                for (Client c : clients) {
                    pump(c, true);
                    if (c.active || c.inFlight) {
                        anyActive = true;
                    }
                }
                cluster.advance(step);
                if (!anyActive) {
                    return;
                }
            }
            fail("INCR drain未在上限内完成（疑似活性问题）: " + summary());
        }

        private void pump(Client c, boolean draining) {
            if (c.inFlight) {
                return; // 等待在途future（advance期间经whenComplete完成）
            }
            if (!c.active) {
                if (draining) {
                    return; // 收尾阶段不发起新逻辑INCR
                }
                c.key = "k" + rng.nextInt(keys);
                c.callTime = stamp();
                c.active = true; // 开启一个新逻辑INCR（reqId保持，直至成功才自增）
            }
            issue(c);
        }

        private void issue(Client c) {
            List<String> live = cluster.liveNodeIds();
            if (live.isEmpty()) {
                return;
            }
            NodeId target = (c.preferred != null && !cluster.isDown(c.preferred.value()))
                            ? c.preferred
                            : NodeId.of(live.get(rng.nextInt(live.size())));
            RaftNode node = cluster.node(target.value());
            c.inFlight = true;
            node.proposeForResult(incrCmd(c.key, c.id, c.reqId))
                    .whenComplete((res, err) -> onDone(c, target, res, err));
        }

        private void onDone(Client c, NodeId target, RaftNode.ProposeResult res, Throwable err) {
            c.inFlight = false;
            if (err == null) {
                long ret = stamp();
                history.add(Op.incr(c.id, c.key, String.valueOf(res.value()), c.callTime, ret));
                recordedPerKey.merge(c.key, 1, Integer::sum);
                c.preferred = target;
                c.reqId++; // 该逻辑INCR确定完成 → 下一个用新reqId
                c.active = false;
            } else {
                // 失败：保持同一 (reqId, key, callTime)，下次tick重试（去重保证最多apply一次）。
                Throwable cause = err instanceof CompletionException ? err.getCause() : err;
                if (cause instanceof NotLeaderException nle && nle.leaderHint() != null) {
                    c.preferred = nle.leaderHint();
                }
            }
        }

        List<Op> history() {
            return history;
        }

        /** 收尾：每个key的最终计数器（取一个在线已收敛节点）必须恰等于其成功INCR数——绝不双增。 */
        void assertCountersMatchIncrementCount() {
            String node = cluster.liveNodeIds().get(0);
            InMemoryKvStateMachine sm = (InMemoryKvStateMachine) cluster.node(node).stateMachine();
            for (Map.Entry<String, Integer> e : recordedPerKey.entrySet()) {
                String value = sm.get(ByteString.copyFromUtf8(e.getKey())).map(ByteString::toStringUtf8).orElse("0");
                assertThat(Long.parseLong(value))
                        .as("key " + e.getKey() + " 计数器 == 成功INCR数（绝不双增）")
                        .isEqualTo((long) e.getValue());
            }
        }

        String summary() {
            return "ops=" + history.size() + " perKey=" + recordedPerKey;
        }

        private static byte[] incrCmd(String key, String clientId, long requestId) {
            return KvCommand.newBuilder()
                    .setOp(KvOp.INCR)
                    .setKey(ByteString.copyFromUtf8(key))
                    .setClientId(clientId)
                    .setRequestId(requestId)
                    .build()
                    .toByteArray();
        }
    }

    private static final class Client {
        final String id;
        NodeId preferred;
        long reqId = 1; // 单调递增；同一reqId的重试由会话去重保证幂等
        String key;
        long callTime; // 当前逻辑INCR的首次发起时刻（跨重试保持）
        boolean active; // 是否有一个尚未成功的逻辑INCR
        boolean inFlight; // 是否有一个proposeForResult future在途

        Client(String id, NodeId preferred) {
            this.id = id;
            this.preferred = preferred;
        }
    }
}
