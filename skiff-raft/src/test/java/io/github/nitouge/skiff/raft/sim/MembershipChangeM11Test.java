package io.github.nitouge.skiff.raft.sim;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import io.github.nitouge.skiff.common.NodeId;
import io.github.nitouge.skiff.proto.gen.KvCommand;
import io.github.nitouge.skiff.proto.gen.KvOp;
import io.github.nitouge.skiff.raft.RaftTiming;
import io.github.nitouge.skiff.raft.Role;
import io.github.nitouge.skiff.raft.memory.InMemoryKvStateMachine;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;

/**
 * 验收标准（确定性sim）：单服务器（single-server）成员变更。
 *
 * <ul>
 *   <li><b>3→5扩容/5→3缩容</b>（持续流量下）：无已提交数据丢失，全程恰好一个leader，所有当前投票者状态机收敛。
 *   <li><b>leader移除自身</b>：Cnew提交后退位，剩余投票者选出新leader，已提交数据不丢。
 *   <li><b>前置条件/守卫</b>：非leader拒绝；一次只允许一个变更在途；绝不移除最后一个投票者；重复添加被拒。
 *   <li><b>变更途中崩溃</b>：把发起变更的leader隔离进少数派，多数派选出新leader，配置保持一致、可续接。
 * </ul>
 *
 * <p>新加入的服务器以当前集群为bootstrap配置、但不含自身构造（见 {@link SimCluster#addNode}）——因此它启动
 * 即为非投票者，绝不竞选，只等待被作为learner追赶并经CONFIG entry提升为voter。
 */
class MembershipChangeM11Test {

    @Test
    void growsFromThreeToFiveUnderContinuousTrafficWithoutLosingData() {
        try (SimCluster cluster = SimCluster.of(1L, RaftTiming.defaults(), "n1", "n2", "n3")) {
            cluster.start();
            cluster.advanceUntilLeader(Duration.ofSeconds(2));
            String leader = cluster.leader().value();

            // 基线写入（并确保当前term的NO-OP已提交——成员变更的前置条件）。
            int seq = proposeBatch(cluster, leader, 0, 3);
            cluster.advance(Duration.ofMillis(300));

            // 3 → 4：加入n4（learner追赶 → 自动提升为voter），期间持续流量。
            cluster.addNode("n4");
            CompletableFuture<Void> add4 = cluster.node(leader).addServer(NodeId.of("n4"));
            seq = driveUntil(cluster, leader, add4, seq);
            assertThat(add4).as("n4加入已提交").isCompleted();
            assertThat(cluster.node(leader).currentVoters()).contains(NodeId.of("n4"));

            // 4 → 5：加入n5，期间持续流量。
            cluster.addNode("n5");
            CompletableFuture<Void> add5 = cluster.node(leader).addServer(NodeId.of("n5"));
            seq = driveUntil(cluster, leader, add5, seq);
            assertThat(add5).as("n5加入已提交").isCompleted();

            // 收尾：再写一批并让集群静默收敛。
            proposeBatch(cluster, leader, seq, 3);
            cluster.advance(Duration.ofSeconds(1));

            assertThat(cluster.leaderCount()).as("全程恰好一个leader").isEqualTo(1L);
            assertThat(cluster.node(leader).currentVoters())
                    .as("现为5投票者")
                    .containsExactlyInAnyOrder(
                            NodeId.of("n1"), NodeId.of("n2"), NodeId.of("n3"),
                            NodeId.of("n4"), NodeId.of("n5"));
            assertConverged(cluster, List.of("n1", "n2", "n3", "n4", "n5"));
            assertThat(sm(cluster, leader)).as("基线数据存活").contains("k0=v");
            cluster.assertInvariants();
        }
    }

    @Test
    void shrinksFromFiveToThreeUnderContinuousTrafficWithoutLosingData() {
        try (SimCluster cluster = SimCluster.of(7L, RaftTiming.defaults(), "n1", "n2", "n3", "n4", "n5")) {
            cluster.start();
            cluster.advanceUntilLeader(Duration.ofSeconds(2));
            String leader = cluster.leader().value();

            int seq = proposeBatch(cluster, leader, 0, 3);
            cluster.advance(Duration.ofMillis(300));

            // 选两个非leader的投票者依次移除（5→4→3）。
            List<String> removable = others(List.of("n1", "n2", "n3", "n4", "n5"), leader);
            String r1 = removable.get(0);
            String r2 = removable.get(1);

            CompletableFuture<Void> rm1 = cluster.node(leader).removeServer(NodeId.of(r1));
            seq = driveUntil(cluster, leader, rm1, seq);
            assertThat(rm1).as(r1 + " 移除已提交").isCompleted();
            assertThat(cluster.node(leader).currentVoters()).doesNotContain(NodeId.of(r1));

            CompletableFuture<Void> rm2 = cluster.node(leader).removeServer(NodeId.of(r2));
            seq = driveUntil(cluster, leader, rm2, seq);
            assertThat(rm2).as(r2 + " 移除已提交").isCompleted();

            proposeBatch(cluster, leader, seq, 3);
            cluster.advance(Duration.ofSeconds(1));

            assertThat(cluster.leaderCount()).as("全程恰好一个leader").isEqualTo(1L);
            List<NodeId> voters = cluster.node(leader).currentVoters();
            assertThat(voters).as("现为3投票者").hasSize(3).doesNotContain(NodeId.of(r1), NodeId.of(r2));
            // 余下的投票者状态机收敛、基线数据存活。
            List<String> remaining = voters.stream().map(NodeId::value).toList();
            assertConverged(cluster, remaining);
            assertThat(sm(cluster, leader)).as("基线数据存活").contains("k0=v");
            cluster.assertInvariants();
        }
    }

    @Test
    void leaderRemovingItselfStepsDownAfterCnewCommits() {
        try (SimCluster cluster = SimCluster.of(3L, RaftTiming.defaults(), "n1", "n2", "n3")) {
            cluster.start();
            cluster.advanceUntilLeader(Duration.ofSeconds(2));
            String oldLeader = cluster.leader().value();
            proposeBatch(cluster, oldLeader, 0, 3);
            cluster.advance(Duration.ofMillis(300));

            CompletableFuture<Void> removeSelf = cluster.node(oldLeader).removeServer(NodeId.of(oldLeader));
            // Cnew提交需余下投票者ack（老leader自身不计入）；提交后老leader退位、余下者重选。
            cluster.advance(Duration.ofSeconds(3));

            assertThat(removeSelf).as("移除自身成功").isCompleted();
            assertThat(cluster.node(oldLeader).role()).as("老leader退位为follower").isEqualTo(Role.FOLLOWER);
            NodeId newLeader = cluster.leader();
            assertThat(newLeader).as("余下投票者选出新leader").isNotNull();
            assertThat(newLeader.value()).isNotEqualTo(oldLeader);
            assertThat(cluster.leaderCount()).isEqualTo(1L);
            assertThat(cluster.node(newLeader.value()).currentVoters())
                    .as("新配置不含老leader")
                    .doesNotContain(NodeId.of(oldLeader))
                    .hasSize(2);
            assertThat(sm(cluster, newLeader.value())).as("已提交数据未丢失").contains("k0=v");
            cluster.assertInvariants();
        }
    }

    @Test
    void enforcesMembershipChangePreconditionsAndGuards() {
        try (SimCluster cluster = SimCluster.of(1L, RaftTiming.defaults(), "n1", "n2", "n3")) {
            cluster.start();
            cluster.advanceUntilLeader(Duration.ofSeconds(2));
            String leader = cluster.leader().value();
            proposeBatch(cluster, leader, 0, 2);
            cluster.advance(Duration.ofMillis(300));
            List<String> followers = others(List.of("n1", "n2", "n3"), leader);

            // (1) 非leader的成员变更被拒（NotLeaderException）。
            CompletableFuture<Void> onFollower = cluster.node(followers.get(0)).addServer(NodeId.of("nX"));
            cluster.drain();
            assertThat(onFollower).as("非leader拒绝").isCompletedExceptionally();

            // (2) 重复添加已有投票者被拒。
            CompletableFuture<Void> dupVoter = cluster.node(leader).addServer(NodeId.of(followers.get(0)));
            cluster.drain();
            assertThat(dupVoter).as("已是投票者，拒绝").isCompletedExceptionally();

            // (3) 一次只允许一个变更在途：第一条removeServer已append未提交时，第二条被拒（Rule A）。
            CompletableFuture<Void> rm1 = cluster.node(leader).removeServer(NodeId.of(followers.get(0)));
            CompletableFuture<Void> rm2 = cluster.node(leader).removeServer(NodeId.of(followers.get(1)));
            cluster.drain();
            assertThat(rm2).as("变更在途，第二条被拒").isCompletedExceptionally();
            cluster.advance(Duration.ofMillis(300));
            assertThat(rm1).as("第一条变更提交").isCompleted();
            cluster.assertInvariants();
        }
    }

    @Test
    void cannotRemoveTheLastVoter() {
        try (SimCluster cluster = SimCluster.singleNode(5L)) {
            cluster.start();
            cluster.advanceUntilLeader(Duration.ofSeconds(2));
            cluster.propose("n1", set("k", "v"));
            cluster.advance(Duration.ofMillis(100));

            CompletableFuture<Void> removeLast = cluster.node("n1").removeServer(NodeId.of("n1"));
            cluster.drain();
            assertThat(removeLast).as("绝不移除最后一个投票者").isCompletedExceptionally();
            assertThat(cluster.node("n1").role()).as("仍是leader").isEqualTo(Role.LEADER);
            cluster.assertInvariants();
        }
    }

    @Test
    void leaderCrashMidChangeLeavesConsistentRecoverableConfig() {
        try (SimCluster cluster = SimCluster.of(2L, RaftTiming.defaults(), "n1", "n2", "n3", "n4", "n5")) {
            cluster.start();
            cluster.advanceUntilLeader(Duration.ofSeconds(2));
            String leader = cluster.leader().value();
            proposeBatch(cluster, leader, 0, 3);
            cluster.advance(Duration.ofMillis(300));

            // 发起一个移除，随后立刻把leader隔离进少数派（模拟变更途中崩溃/失联）。
            List<String> others = others(List.of("n1", "n2", "n3", "n4", "n5"), leader);
            cluster.node(leader).removeServer(NodeId.of(others.get(0)));
            cluster.drain();
            cluster.partition(List.of(leader), others); // leader在少数派（1/5），无法再提交任何东西

            // 多数派（4/5）选出新leader。
            cluster.advance(Duration.ofSeconds(3));
            NodeId newLeader = pickMajorityLeader(cluster, others);
            assertThat(newLeader).as("多数派选出新leader").isNotNull();

            // 新leader提交自己的NO-OP后即可服务；配置在多数派内一致、可续接（继续做成员变更）。
            proposeBatch(cluster, newLeader.value(), 100, 2);
            cluster.advance(Duration.ofSeconds(1));
            CompletableFuture<Void> follow = cluster.node(newLeader.value()).removeServer(NodeId.of(others.get(1)));
            cluster.advance(Duration.ofSeconds(2));
            assertThat(follow).as("新leader能在一致配置上续接成员变更").isCompleted();

            assertThat(majorityLeaderCount(cluster, others)).as("多数派内恰好一个leader").isEqualTo(1L);
            cluster.assertInvariants();
        }
    }

    // --- helpers --------------------------------------------------------------

    /** 提交 {@code count} 条写入（key = "k{start..}"），返回下一个序号。 */
    private static int proposeBatch(SimCluster cluster, String leader, int start, int count) {
        for (int i = 0; i < count; i++) {
            cluster.propose(leader, set("k" + (start + i), "v"));
        }
        return start + count;
    }

    /** 持续流量并推进时间，直到 {@code target} future完成或达到迭代上限；返回下一个写序号。 */
    private static int driveUntil(
            SimCluster cluster, String leader, CompletableFuture<Void> target, int seq) {
        for (int i = 0; i < 60 && !target.isDone(); i++) {
            cluster.propose(leader, set("k" + (seq++), "v"));
            cluster.advance(Duration.ofMillis(60));
        }
        return seq;
    }

    private static void assertConverged(SimCluster cluster, List<String> ids) {
        String reference = sm(cluster, ids.get(0));
        for (String id : ids) {
            assertThat(sm(cluster, id)).as("节点 " + id + " 状态机收敛").isEqualTo(reference);
        }
    }

    private static NodeId pickMajorityLeader(SimCluster cluster, List<String> majority) {
        NodeId best = null;
        long bestTerm = -1;
        for (String id : majority) {
            if (cluster.node(id).role() == Role.LEADER && cluster.node(id).currentTerm() > bestTerm) {
                bestTerm = cluster.node(id).currentTerm();
                best = NodeId.of(id);
            }
        }
        return best;
    }

    private static long majorityLeaderCount(SimCluster cluster, List<String> majority) {
        return majority.stream().filter(id -> cluster.node(id).role() == Role.LEADER).count();
    }

    private static String sm(SimCluster cluster, String id) {
        return ((InMemoryKvStateMachine) cluster.node(id).stateMachine()).digest();
    }

    private static List<String> others(List<String> all, String leader) {
        return all.stream().filter(id -> !id.equals(leader)).toList();
    }

    private static byte[] set(String key, String value) {
        return KvCommand.newBuilder()
                .setOp(KvOp.SET)
                .setKey(ByteString.copyFromUtf8(key))
                .setValue(ByteString.copyFromUtf8(value))
                .build()
                .toByteArray();
    }
}
